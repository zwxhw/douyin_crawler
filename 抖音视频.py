"""
抖音财经博主视频内容爬虫（Playwright + API 混合版）
==================================================
用 Playwright 打开真实浏览器绕过反爬检测，
监听页面发出的 API 请求直接拿 JSON 数据，
结合并发、断点保存、指数退避重试等优化。

修复版 v2:
- 启动前自动复制 Chrome 用户数据到临时目录（避免锁冲突）
- 注入反检测 JS（navigator.webdriver, chrome.runtime, plugins 等）
- 正确使用 API 拦截器获取搜索数据（而不是只靠 DOM 抓取）
- 过滤 /user/self 等导航链接，只提取真正的搜索结果用户
- 更智能的验证等待（轮询 body 内容直到验证消失）
"""

import asyncio
import json
import logging
import os
import re
import shutil
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

import pandas as pd
from playwright.async_api import (
    async_playwright,
    Page,
    Browser,
    BrowserContext,
    TimeoutError as PlaywrightTimeoutError,
)

# ==================== 日志 ====================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-5s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("douyin")

# ==================== 配置 ====================
@dataclass
class Config:
    search_keyword: str = "财经"
    top_author_num: int = 100
    video_per_author: int = 1       # 每人最新 1 条视频
    scroll_times: int = 50    # 搜索页滚动次数（配合 API 拦截累积用户）

    max_concurrent_videos: int = 5       # 同时处理的视频数
    max_concurrent_authors: int = 2      # 同时处理的博主数
    max_retries: int = 3
    retry_base_delay: float = 2.0

    delay_short: tuple = (1.0, 2.5)
    delay_medium: tuple = (2.0, 4.0)
    delay_long: tuple = (3.0, 7.0)

    autosave_every: int = 5

    headless: bool = False
    viewport_width: int = 1600
    viewport_height: int = 960
    user_agent: str = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/130.0.0.0 Safari/537.36"
    )

    output_excel: str = "抖音财经TOP100博主_观点分析.xlsx"
    output_opinion_excel: str = "抖音财经TOP100博主_观点汇总.xlsx"
    output_raw_excel: str = "抖音财经TOP100博主_原始视频.xlsx"
    autosave_prefix: str = "_autosave"

    # 反检测：把系统 Chrome 的 User Data 复制到临时目录，
    # 避免 Chrome 已在运行时 Playwright 无法独占的问题
    copy_chrome_profile: bool = True
    chrome_profile_dir: Optional[str] = None  # 启动时自动填充


cfg = Config()

_shutdown_flag = False

def _signal_handler(signum, frame):
    global _shutdown_flag
    log.warning("收到中断信号，正在优雅退出…")
    _shutdown_flag = True

signal.signal(signal.SIGINT, _signal_handler)
signal.signal(signal.SIGTERM, _signal_handler)


# ==================== 工具 ====================

async def random_sleep(min_s: float, max_s: float) -> None:
    import random
    await asyncio.sleep(random.uniform(min_s, max_s))


def parse_fans_num(fans_str: str) -> float:
    match = re.search(r"[\d.]+", fans_str)
    if not match:
        return 0.0
    num = float(match.group())
    if "亿" in fans_str:
        return num * 100_000_000
    if "万" in fans_str:
        return num * 10_000
    if "千" in fans_str:
        return num * 1_000
    return num


def save_to_excel(data: list[dict], filename: str) -> None:
    if not data:
        log.warning("无数据可保存 → %s", filename)
        return
    df = pd.DataFrame(data)
    df.to_excel(filename, index=False, engine="openpyxl")
    log.info("已保存 %d 条数据 → %s", len(data), filename)


# ==================== Chrome Profile 拷贝 ====================

def _copy_chrome_profile(src_dir: str) -> str:
    """把系统 Chrome 的 User Data 复制到临时目录，避免锁冲突"""
    tmp = os.path.join(os.environ.get("TEMP", os.path.expanduser("~")),
                       "douyin_chrome_profile")
    # 先删掉旧副本（上次残留）
    if os.path.exists(tmp):
        try:
            shutil.rmtree(tmp, ignore_errors=True)
        except Exception:
            pass
    os.makedirs(tmp, exist_ok=True)

    # 只复制必要文件，跳过锁文件和大缓存
    skip_patterns = {"SingletonLock", "SingletonSocket", "Lockfile",
                     "RunningChromeVersion", "Local State",
                     "ShaderCache", "GrShaderCache", "Cache",
                     "Code Cache", "GPUCache", "DawnGraphiteCache",
                     "DawnWebGPUCache", "GraphiteDawnCache",
                     "Safe Browsing", "FileTypePolicies",
                     "FirstPartySetsPreloaded",
                     "OptimizationHints", "OriginTrials",
                     "PrivacySandboxAttestationsPreloaded",
                     "Segmentation", "Subresource Filter",
                     "TrustTokenKeyCommitments",
                     "component_crx_cache",
                     "extensions_crx_cache",
                     "BrowserMetrics", "Crashpad",
                     "Default/Service Worker/CacheStorage",
                     "Default/Service Worker/ScriptCache",
                     "Default/Code Cache",
                     "Default/Cache",
                     "Default/GPUCache",
                     "Default/DawnGraphiteCache",
                     "Default/DawnWebGPUCache",
                     "Default/GraphiteDawnCache",
                     "Default/shared_proto_db",
                     }

    n_copied = 0
    for entry in os.listdir(src_dir):
        if entry in skip_patterns:
            continue
        if entry.startswith("."):
            continue
        src = os.path.join(src_dir, entry)
        dst = os.path.join(tmp, entry)
        try:
            if os.path.isdir(src):
                shutil.copytree(src, dst, ignore_dangling_symlinks=True,
                                ignore=shutil.ignore_patterns(
                                    "SingletonLock", "SingletonSocket",
                                    "Lockfile", "*.lock", "*.tmp"))
            else:
                shutil.copy2(src, dst)
            n_copied += 1
        except Exception:
            pass

    log.info("✓ Chrome 用户数据已复制到临时目录（%d 项）→ %s", n_copied, tmp)
    return tmp


# ==================== 反检测 JS ====================

STEALTH_JS = """
// 移除 webdriver 标记
Object.defineProperty(navigator, 'webdriver', { get: () => false });

// 伪造 chrome.runtime
window.chrome = {
    runtime: {},
    loadTimes: function() {},
    csi: function() {},
    app: {}
};

// 伪造 plugins（真实浏览器通常有插件）
Object.defineProperty(navigator, 'plugins', {
    get: () => [1, 2, 3, 4, 5]
});

// 伪造 languages
Object.defineProperty(navigator, 'languages', {
    get: () => ['zh-CN', 'zh', 'en']
});

// 移除 "HeadlessChrome" 标记
const originalUserAgent = navigator.userAgent;
Object.defineProperty(navigator, 'userAgent', {
    get: () => originalUserAgent.replace(/HeadlessChrome/g, 'Chrome')
});

// 修复 permissions
const origQuery = window.navigator.permissions.query;
window.navigator.permissions.query = (parameters) => (
    parameters.name === 'notifications' ?
    Promise.resolve({state: Notification.permission}) :
    origQuery(parameters)
);
"""


# ==================== API 响应拦截 ====================

async def intercept_search_api(page: Page) -> dict:
    """
    监听搜索 API 响应。
    等待页面发出搜索相关 API 请求并捕获响应 JSON。
    累积所有分页请求中的用户数据。
    """
    captured: dict = {"_responses": 0}

    async def on_response(response):
        url = response.url
        # 匹配多种搜索 API 路径
        if any(kw in url for kw in ["/aweme/v1/web/discover/search/",
                                     "/aweme/v1/web/general/search/",
                                     "/aweme/v1/web/search/"]):
            try:
                body = await response.json()
                captured["_responses"] += 1
                # 提取用户列表并累积
                user_list_data = body.get("user_list") or body.get("data")
                if isinstance(user_list_data, dict):
                    user_list_data = (user_list_data.get("user_list")
                                      or user_list_data.get("list")
                                      or [])
                if isinstance(user_list_data, list):
                    if "user_list" not in captured:
                        captured["user_list"] = []
                    captured["user_list"].extend(user_list_data)
                    log.debug("捕获到搜索 API #%d，累计 %d 用户",
                              captured["_responses"], len(captured["user_list"]))
                elif not captured.get("user_list"):
                    # 首响应没有 user_list，存整个 body 备用
                    captured.update(body)
                    log.debug("捕获到搜索 API（完整）: %s", url[:120])
            except Exception:
                pass

    page.on("response", on_response)
    return captured  # 返回引用，调用方轮询检查


async def intercept_user_posts_api(page: Page) -> dict:
    """监听用户作品 API 响应"""
    captured: dict = {}

    async def on_response(response):
        if "/aweme/v1/web/aweme/post/" in response.url and not captured:
            try:
                body = await response.json()
                captured.update(body)
                log.debug("捕获到作品 API")
            except Exception:
                pass

    page.on("response", on_response)
    return captured


# ==================== 核心爬取 ====================

def _extract_users_from_api(data: dict) -> list[dict]:
    """从搜索 API 响应中提取用户列表"""
    users = []
    try:
        # 尝试多种路径
        for key in ("user_list", "data", "user_list_data", "search_result"):
            val = data.get(key)
            if val is None:
                continue
            if isinstance(val, dict):
                val = val.get("user_list") or val.get("list") or val.get("users") or val
            if isinstance(val, list):
                user_list = val
                break
        else:
            return users

        for item in user_list:
            info = item.get("user_info") or item
            sec_uid = info.get("sec_uid", "")
            if not sec_uid:
                continue
            users.append({
                "sec_user_id": sec_uid,
                "nickname": info.get("nickname", ""),
                "unique_id": info.get("unique_id", ""),
                "follower_count": info.get("follower_count", 0),
                "total_favorited": info.get("total_favorited", 0),
                "aweme_count": info.get("aweme_count", 0),
                "signature": info.get("signature", ""),
            })
    except Exception as e:
        log.debug("解析用户数据出错: %s", e)
    return users


def _extract_videos_from_api(data: dict) -> list[dict]:
    """从作品 API 响应中提取视频列表"""
    aweme_list = data.get("aweme_list") or data.get("data") or []
    if isinstance(aweme_list, dict):
        aweme_list = aweme_list.get("aweme_list") or aweme_list.get("list") or []

    videos = []
    for aweme in aweme_list:
        statistics = aweme.get("statistics", {})
        desc = aweme.get("desc", "")
        tags = re.findall(r"#[一-龥a-zA-Z0-9_]+", desc)

        videos.append({
            "视频完整发布文案": desc,
            "视频话题标签": "、".join(tags),
            "点赞数": str(statistics.get("digg_count", 0)),
            "评论数": str(statistics.get("comment_count", 0)),
            "收藏数": str(statistics.get("collect_count", 0)),
            "转发数": str(statistics.get("share_count", 0)),
            "发布时间": datetime.fromtimestamp(
                aweme.get("create_time", 0)
            ).strftime("%Y-%m-%d %H:%M:%S"),
            "视频网页链接": aweme.get("share_url", ""),
            "视频封面标题": desc[:50] if desc else "",
            "播放数": str(statistics.get("play_count", 0)),
        })
    return videos


# ==================== 财经观点分析模块 ====================

# ── A股主要股票词典（名称 → 代码）──
STOCK_DICT: dict[str, str] = {
    # === 白酒/消费 ===
    "贵州茅台": "600519", "五粮液": "000858", "泸州老窖": "000568",
    "山西汾酒": "600809", "洋河股份": "002304", "古井贡酒": "000596",
    "伊利股份": "600887", "海天味业": "603288", "金龙鱼": "300999",
    "中国中免": "601880", "格力电器": "000651", "美的集团": "000333",
    "海尔智家": "600690",
    # === 新能源/电池 ===
    "宁德时代": "300750", "比亚迪": "002594", "隆基绿能": "601012",
    "阳光电源": "300274", "通威股份": "600438", "天合光能": "688599",
    "晶澳科技": "002459", "TCL中环": "002129", "亿纬锂能": "300014",
    "赣锋锂业": "002460", "天齐锂业": "002466", "华友钴业": "603799",
    "恩捷股份": "002812", "先导智能": "300450", "国轩高科": "002074",
    "当升科技": "300073", "容百科技": "688005",
    # === 新能源汽车 ===
    "赛力斯": "601127", "理想汽车": "LI", "小鹏汽车": "XPEV",
    "蔚来": "NIO", "长城汽车": "601633", "长安汽车": "000625",
    "上汽集团": "600104", "广汽集团": "601238", "江淮汽车": "600418",
    # === 半导体/芯片 ===
    "中芯国际": "688981", "北方华创": "002371", "韦尔股份": "603501",
    "中微公司": "688012", "兆易创新": "603986", "卓胜微": "300782",
    "紫光国微": "002049", "长电科技": "600584", "通富微电": "002156",
    "华天科技": "002185", "圣邦股份": "300661", "斯达半导": "603290",
    "澜起科技": "688008", "寒武纪": "688256", "海光信息": "688041",
    "龙芯中科": "688047", "景嘉微": "300474",
    # === AI/人工智能 ===
    "科大讯飞": "002230", "商汤": "00020", "云从科技": "688327",
    "格灵深瞳": "688207", "拓尔思": "300229", "昆仑万维": "300418",
    "三六零": "601360", "中科曙光": "603019", "浪潮信息": "000977",
    "工业富联": "601138", "中兴通讯": "000063",
    # === 银行 ===
    "工商银行": "601398", "建设银行": "601939", "农业银行": "601288",
    "中国银行": "601988", "招商银行": "600036", "兴业银行": "601166",
    "平安银行": "000001", "宁波银行": "002142", "邮储银行": "601658",
    "交通银行": "601328",
    # === 券商/保险 ===
    "中信证券": "600030", "东方财富": "300059", "华泰证券": "601688",
    "国泰君安": "601211", "海通证券": "600837", "中国平安": "601318",
    "中国人寿": "601628", "中国太保": "601601", "新华保险": "601336",
    "同花顺": "300033", "指南针": "300803",
    # === 医药 ===
    "恒瑞医药": "600276", "药明康德": "603259", "迈瑞医疗": "300760",
    "片仔癀": "600436", "长春高新": "000661", "爱尔眼科": "300015",
    "通策医疗": "600763", "智飞生物": "300122", "康泰生物": "300601",
    "沃森生物": "300142", "复星医药": "600196", "以岭药业": "002603",
    # === 光伏/储能 ===
    "晶科能源": "688223", "天合光能": "688599", "东方日升": "300118",
    "锦浪科技": "300763", "固德威": "688390", "派能科技": "688063",
    "德业股份": "605117",
    # === 军工 ===
    "中航沈飞": "600760", "中航西飞": "000768", "航发动力": "600893",
    "中国船舶": "600150", "中船防务": "600685", "中国重工": "601989",
    # === 房地产 ===
    "万科A": "000002", "保利发展": "600048", "招商蛇口": "001979",
    "金地集团": "600383", "绿地控股": "600606",
    # === 有色/资源 ===
    "紫金矿业": "601899", "洛阳钼业": "603993", "中国铝业": "601600",
    "北方稀土": "600111", "盛和资源": "600392", "中矿资源": "002738",
    # === 电力/能源 ===
    "长江电力": "600900", "华能国际": "600011", "中国核电": "601985",
    "三峡能源": "600905", "中国神华": "601088", "陕西煤业": "601225",
    "兖矿能源": "600188",
    # === 通信/5G ===
    "中国移动": "600941", "中国电信": "601728", "中国联通": "600050",
    # === 计算机/软件 ===
    "用友网络": "600588", "金山办公": "688111", "深信服": "300454",
    "奇安信": "688561", "宝信软件": "600845", "恒生电子": "600570",
    # === 传媒/互联网 ===
    "分众传媒": "002027", "芒果超媒": "300413", "光线传媒": "300251",
    "三七互娱": "002555", "完美世界": "002624", "快手": "01024",
    "美团": "03690", "腾讯控股": "00700", "阿里巴巴": "09988",
    "京东": "09618", "百度": "09888", "网易": "09999",
    # === 其他热门 ===
    "中信建投": "601066", "中金公司": "601995", "京东方A": "000725",
    "立讯精密": "002475", "歌尔股份": "002241", "蓝思科技": "300433",
    "汇川技术": "300124", "三一重工": "600031", "恒立液压": "601100",
    "潍柴动力": "000338", "福耀玻璃": "600660", "海螺水泥": "600585",
    "牧原股份": "002714", "温氏股份": "300498", "新希望": "000876",
    "顺丰控股": "002352", "中远海控": "601919",
}

# ── 板块分类（板块名 → 相关股票列表）──
SECTOR_DICT: dict[str, list[str]] = {
    "白酒": ["贵州茅台", "五粮液", "泸州老窖", "山西汾酒", "洋河股份", "古井贡酒"],
    "新能源": ["宁德时代", "比亚迪", "隆基绿能", "阳光电源", "通威股份", "亿纬锂能",
               "赣锋锂业", "天齐锂业", "华友钴业"],
    "新能源汽车": ["比亚迪", "赛力斯", "长城汽车", "长安汽车", "理想汽车", "小鹏汽车", "蔚来"],
    "光伏": ["隆基绿能", "通威股份", "晶澳科技", "天合光能", "TCL中环", "阳光电源",
             "晶科能源", "东方日升", "锦浪科技"],
    "半导体": ["中芯国际", "北方华创", "韦尔股份", "中微公司", "兆易创新", "卓胜微",
              "紫光国微", "长电科技", "寒武纪", "海光信息"],
    "AI": ["科大讯飞", "寒武纪", "海光信息", "昆仑万维", "三六零", "云从科技"],
    "银行": ["工商银行", "建设银行", "农业银行", "中国银行", "招商银行", "兴业银行", "平安银行"],
    "券商": ["中信证券", "东方财富", "华泰证券", "国泰君安", "海通证券", "中信建投", "中金公司"],
    "医药": ["恒瑞医药", "药明康德", "迈瑞医疗", "片仔癀", "长春高新", "爱尔眼科", "智飞生物"],
    "军工": ["中航沈飞", "中航西飞", "航发动力", "中国船舶", "中国重工"],
    "有色": ["紫金矿业", "洛阳钼业", "中国铝业", "北方稀土", "赣锋锂业", "天齐锂业"],
    "电力": ["长江电力", "华能国际", "中国核电", "三峡能源"],
    "煤炭": ["中国神华", "陕西煤业", "兖矿能源"],
    "互联网": ["腾讯控股", "阿里巴巴", "美团", "京东", "百度", "快手", "网易"],
}

# ── 多空观点关键词 ──
SENTIMENT_WORDS: dict[str, dict[str, list[str]]] = {
    "看多": {
        "keywords": [
            "看涨", "看多", "利好", "买入", "加仓", "满仓", "重仓", "建仓",
            "起飞", "爆发", "突破", "大涨", "涨停", "翻倍", "暴涨", "拉升",
            "抄底", "底部", "筑底", "反弹", "反转", "开启", "拐点", "回暖",
            "主升浪", "牛市", "行情", "吃肉", "做多", "多头", "新高",
            "放量", "增量", "流入", "抢筹", "回购", "增持", "低估", "价值",
            "业绩预增", "超预期", "分红", "高股息", "成长", "龙头",
            "稳了", "机会", "上车", "布局", "埋伏", "持有待涨",
            "强势", "坚挺", "逆势", "抗跌",
        ],
        "weight": 1.0,
    },
    "看空": {
        "keywords": [
            "看跌", "看空", "利空", "卖出", "减仓", "清仓", "空仓", "出货",
            "崩盘", "暴跌", "大跌", "跌停", "跳水", "杀跌", "踩踏",
            "见顶", "高位", "泡沫", "回调", "调整", "下行", "下跌", "阴跌",
            "跌破", "破位", "失守", "支撑", "压力", "阻力", "套牢", "解套",
            "做空", "空头", "熊市", "退潮", "熄火", "降温",
            "缩量", "流出", "减持", "套现", "减持", "暴雷", "踩雷",
            "业绩预亏", "亏损", "不及预期", "下滑", "萎缩",
            "危险", "风险", "远离", "观望", "别碰", "跑路",
            "弱势", "疲软", "低迷", "惨淡",
        ],
        "weight": 1.0,
    },
    "中性": {
        "keywords": [
            "震荡", "横盘", "盘整", "波动", "反复",
            "持有", "不动", "观望", "等待", "耐心",
            "谨慎", "分化", "轮动", "切换",
            "不确定性", "待观察", "边走边看",
        ],
        "weight": 0.0,
    },
}


def _find_stocks_in_text(text: str) -> list[tuple[str, str, int]]:
    """在文本中查找提及的股票，返回 [(股票名, 代码, 位置), ...]"""
    found = []
    text_lower = text.lower()
    for name, code in STOCK_DICT.items():
        pos = text.find(name)
        if pos >= 0:
            # 优先匹配长名称（如"宁德时代"比"宁德"更准确）
            found.append((name, code, pos))
    # 按位置排序
    found.sort(key=lambda x: x[2])
    # 去重：如果两个匹配有重叠，保留长的
    filtered = []
    for i, (name, code, pos) in enumerate(found):
        end = pos + len(name)
        # 检查是否与之前的重叠
        overlap = False
        for prev_name, _, prev_pos in filtered:
            prev_end = prev_pos + len(prev_name)
            if pos < prev_end and prev_pos < end:
                overlap = True
                # 保留更长的名称
                if len(name) > len(prev_name):
                    filtered[-1] = (name, code, pos)
                break
        if not overlap:
            filtered.append((name, code, pos))
    return filtered


def _analyze_sentiment(text: str, stock_pos: int, stock_name: str) -> dict:
    """
    分析某只股票附近文本的多空倾向。
    取股票名前后各 80 字作为窗口，统计多空关键词。
    如果 stock_name 为空，则分析全文。
    """
    if stock_name:
        window_start = max(0, stock_pos - 80)
        window_end = min(len(text), stock_pos + len(stock_name) + 80)
        window = text[window_start:window_end]
    else:
        window = text  # 分析全文

    bullish_hits = []
    bearish_hits = []
    neutral_hits = []

    for word in SENTIMENT_WORDS["看多"]["keywords"]:
        count = window.count(word)
        if count > 0:
            bullish_hits.append(f"{word}({count})")

    for word in SENTIMENT_WORDS["看空"]["keywords"]:
        count = window.count(word)
        if count > 0:
            bearish_hits.append(f"{word}({count})")

    for word in SENTIMENT_WORDS["中性"]["keywords"]:
        count = window.count(word)
        if count > 0:
            neutral_hits.append(f"{word}({count})")

    bullish_score = sum(int(h.split("(")[1].rstrip(")")) for h in bullish_hits)
    bearish_score = sum(int(h.split("(")[1].rstrip(")")) for h in bearish_hits)
    neutral_score = sum(int(h.split("(")[1].rstrip(")")) for h in neutral_hits)

    # 判断倾向
    net = bullish_score - bearish_score
    if net >= 2:
        sentiment = "看多"
        confidence = "高" if net >= 4 else "中"
    elif net <= -2:
        sentiment = "看空"
        confidence = "高" if net <= -4 else "中"
    elif bullish_score > 0 and bearish_score == 0:
        sentiment = "看多"
        confidence = "低"
    elif bearish_score > 0 and bullish_score == 0:
        sentiment = "看空"
        confidence = "低"
    elif neutral_score > 0 and bullish_score == 0 and bearish_score == 0:
        sentiment = "中性"
        confidence = "中"
    else:
        sentiment = "无明确观点"
        confidence = "低"

    # 提取包含股票名和关键词的核心观点句
    key_sentences = []
    sentences = re.split(r"[。！？\n;；]", window)
    for sent in sentences:
        if stock_name in sent and (bullish_hits or bearish_hits or neutral_hits):
            clean = sent.strip()
            if len(clean) > 5 and clean not in key_sentences:
                key_sentences.append(clean)

    return {
        "sentiment": sentiment,
        "confidence": confidence,
        "bullish_hits": "、".join(bullish_hits[:5]) if bullish_hits else "",
        "bearish_hits": "、".join(bearish_hits[:5]) if bearish_hits else "",
        "neutral_hits": "、".join(neutral_hits[:3]) if neutral_hits else "",
        "key_sentences": "；".join(key_sentences[:3]),
        "bullish_score": bullish_score,
        "bearish_score": bearish_score,
    }


def analyze_video_content(desc: str, tags: str, nickname: str,
                          follower_count: int = 0,
                          video_url: str = "",
                          publish_time: str = "") -> dict:
    """
    分析单条视频的文案内容，提取股票观点。

    返回 dict:
        - 博主昵称, 粉丝数量, 视频文案摘要, 涉及股票, 股票代码,
          观点倾向, 核心观点, 多空关键词, 置信度, 视频链接, 发布时间
    """
    if not desc:
        return {
            "博主昵称": nickname,
            "粉丝数量": follower_count,
            "视频文案摘要": "(无文案)",
            "话题标签": tags,
            "涉及股票": "",
            "股票代码": "",
            "观点倾向": "无文案",
            "核心观点": "",
            "多空关键词": "",
            "置信度": "—",
            "视频链接": video_url,
            "发布时间": publish_time,
        }

    # 找到文案中提及的股票
    stocks = _find_stocks_in_text(desc)

    if not stocks:
        # 没匹配到具体股票，尝试做整体情绪分析
        overall = _analyze_sentiment(desc, 0, "")
        return {
            "博主昵称": nickname,
            "粉丝数量": follower_count,
            "视频文案摘要": desc[:150].replace("\n", " "),
            "话题标签": tags,
            "涉及股票": "（未提及具体股票）",
            "股票代码": "",
            "观点倾向": overall["sentiment"],
            "核心观点": desc[:200].replace("\n", " "),
            "多空关键词": f"看多: {overall['bullish_hits']}; 看空: {overall['bearish_hits']}",
            "置信度": overall["confidence"],
            "视频链接": video_url,
            "发布时间": publish_time,
        }

    # 对每只股票做分析，汇总结果
    stock_results = []
    for sname, scode, spos in stocks:
        result = _analyze_sentiment(desc, spos, sname)
        stock_results.append((sname, scode, result))

    # 汇总
    all_names = "、".join(s[0] for s in stock_results)
    all_codes = "、".join(s[1] for s in stock_results)

    # 观点倾向：取大多数股票的方向
    sentiments = [s[2]["sentiment"] for s in stock_results]
    bullish_count = sentiments.count("看多")
    bearish_count = sentiments.count("看空")
    if bullish_count > bearish_count:
        overall_sentiment = "看多"
    elif bearish_count > bullish_count:
        overall_sentiment = "看空"
    else:
        overall_sentiment = "中性"

    # 置信度取最高
    conf_order = {"高": 3, "中": 2, "低": 1}
    best_conf = max(stock_results, key=lambda s: conf_order.get(s[2]["confidence"], 0))

    # 拼接核心观点
    all_views = []
    for sname, scode, r in stock_results:
        if r["key_sentences"]:
            all_views.append(f"【{sname}】{r['key_sentences']}")
    core_view = "；".join(all_views[:5])

    # 多空关键词汇总
    bull_all = set()
    bear_all = set()
    for _, _, r in stock_results:
        if r["bullish_hits"]:
            for h in r["bullish_hits"].split("、"):
                bull_all.add(h)
        if r["bearish_hits"]:
            for h in r["bearish_hits"].split("、"):
                bear_all.add(h)
    bull_str = "、".join(sorted(bull_all)[:8]) if bull_all else ""
    bear_str = "、".join(sorted(bear_all)[:8]) if bear_all else ""

    return {
        "博主昵称": nickname,
        "粉丝数量": follower_count,
        "视频文案摘要": desc[:150].replace("\n", " "),
        "话题标签": tags,
        "涉及股票": all_names,
        "股票代码": all_codes,
        "观点倾向": overall_sentiment,
        "核心观点": core_view or desc[:200].replace("\n", " "),
        "多空关键词": f"📈看多: {bull_str}; 📉看空: {bear_str}" if bull_str or bear_str else "",
        "置信度": best_conf[2]["confidence"],
        "视频链接": video_url,
        "发布时间": publish_time,
    }


def aggregate_opinions(opinions: list[dict]) -> dict[str, pd.DataFrame]:
    """
    汇总所有博主的观点，生成多种维度的汇总表。

    返回 dict:
        "by_stock": 按股票汇总（看多/看空/中性人数 + 代表性观点）
        "by_sector": 按板块汇总
        "top_concern": 最受关注股票 TOP20
        "bullish_consensus": 一致看多股票
        "bearish_consensus": 一致看空股票
        "most_divergent": 最多分歧股票
    """
    if not opinions:
        log.warning("无观点数据可汇总")
        return {}

    # ── 构建 股票 → 观点列表 的映射 ──
    stock_views: dict[str, dict] = {}  # {股票名: {bullish: [], bearish: [], neutral: [], code: ""}}

    for op in opinions:
        stock_names = op.get("涉及股票", "")
        if not stock_names or stock_names.startswith("（未提及"):
            continue
        sentiment = op.get("观点倾向", "")
        nickname = op.get("博主昵称", "")
        view_text = op.get("核心观点", "")

        for sname in stock_names.split("、"):
            sname = sname.strip()
            if not sname or sname not in STOCK_DICT:
                continue
            if sname not in stock_views:
                stock_views[sname] = {
                    "code": STOCK_DICT.get(sname, ""),
                    "看多": [],
                    "看空": [],
                    "中性": [],
                    "无明确观点": [],
                }
            cat = sentiment if sentiment in stock_views[sname] else "无明确观点"
            stock_views[sname][cat].append({
                "博主": nickname,
                "观点": view_text[:120] if view_text else "",
            })

    # ── 按股票汇总 DataFrame ──
    stock_rows = []
    for sname, data in sorted(stock_views.items(),
                               key=lambda x: len(x[1]["看多"]) + len(x[1]["看空"]),
                               reverse=True):
        bull_n = len(data["看多"])
        bear_n = len(data["看空"])
        neut_n = len(data["中性"])
        other_n = len(data["无明确观点"])
        total = bull_n + bear_n + neut_n + other_n

        # 主流观点
        if bull_n > bear_n and bull_n > neut_n:
            mainstream = "看多为主"
        elif bear_n > bull_n and bear_n > neut_n:
            mainstream = "看空为主"
        elif neut_n > bull_n and neut_n > bear_n:
            mainstream = "中性观望"
        else:
            mainstream = "分歧较大" if bull_n > 0 and bear_n > 0 else "关注度低"

        # 代表性博主
        rep_bloggers = []
        for cat in ["看多", "看空", "中性"]:
            for item in data[cat][:3]:
                tag = {"看多": "📈", "看空": "📉", "中性": "➡️"}.get(cat, "")
                rep_bloggers.append(f"{tag}{item['博主']}")

        stock_rows.append({
            "股票名称": sname,
            "股票代码": data["code"],
            "提及次数": total,
            "看多人数": bull_n,
            "看空人数": bear_n,
            "中性人数": neut_n,
            "主流倾向": mainstream,
            "代表性博主": "、".join(rep_bloggers[:10]),
        })

    df_stock = pd.DataFrame(stock_rows)

    # ── 按板块汇总 ──
    sector_rows = []
    for sector, sector_stocks in SECTOR_DICT.items():
        bull_total = 0
        bear_total = 0
        neut_total = 0
        mentioned_stocks = []
        for s in sector_stocks:
            if s in stock_views:
                data = stock_views[s]
                bull_total += len(data["看多"])
                bear_total += len(data["看空"])
                neut_total += len(data["中性"])
                mentioned_stocks.append(s)

        if mentioned_stocks:
            total = bull_total + bear_total + neut_total
            if bull_total > bear_total:
                sector_sentiment = "整体看多"
            elif bear_total > bull_total:
                sector_sentiment = "整体看空"
            else:
                sector_sentiment = "多空均衡"

            sector_rows.append({
                "板块": sector,
                "涉及股票数": len(mentioned_stocks),
                "总观点数": total,
                "看多": bull_total,
                "看空": bear_total,
                "中性": neut_total,
                "板块倾向": sector_sentiment,
                "涉及股票": "、".join(mentioned_stocks),
            })

    df_sector = pd.DataFrame(sector_rows)

    # ── 最受关注 TOP20 ──
    df_top = df_stock.head(20).copy() if len(df_stock) > 0 else pd.DataFrame()

    # ── 一致看多（看多>=2 且 看空=0）──
    bullish_consensus = df_stock[(df_stock["看多人数"] >= 2) & (df_stock["看空人数"] == 0)] \
        .sort_values("看多人数", ascending=False) if len(df_stock) > 0 else pd.DataFrame()

    # ── 一致看空（看空>=2 且 看多=0）──
    bearish_consensus = df_stock[(df_stock["看空人数"] >= 2) & (df_stock["看多人数"] == 0)] \
        .sort_values("看空人数", ascending=False) if len(df_stock) > 0 else pd.DataFrame()

    # ── 最多分歧（看多>0 且 看空>0，按总提及数排序）──
    divergent = df_stock[(df_stock["看多人数"] > 0) & (df_stock["看空人数"] > 0)] \
        .sort_values("提及次数", ascending=False) if len(df_stock) > 0 else pd.DataFrame()

    return {
        "by_stock": df_stock,
        "by_sector": df_sector,
        "top_concern": df_top,
        "bullish_consensus": bullish_consensus,
        "bearish_consensus": bearish_consensus,
        "most_divergent": divergent,
    }


# ── 需要排除的导航类 sec_uid ──
_SELF_NAV_UIDS = {"self", "MS4wLjABAAAA", ""}

_NAV_NICKNAMES = {"我的", "喜欢", "收藏", "观看历史", "浏览记录",
                  "搜索记录", "我的喜欢", "我的收藏", "观看历史30天内",
                  "她说我有格调"}


def _is_nav_link(sec_uid: str, nickname: str) -> bool:
    """排除自己主页、收藏、喜欢等导航链接"""
    if sec_uid in _SELF_NAV_UIDS:
        return True
    if len(sec_uid) < 5:
        return True
    if nickname.strip() in _NAV_NICKNAMES:
        return True
    return False


async def search_users_via_browser(page: Page) -> list[dict]:
    """
    通过浏览器访问搜索页，拦截 API 响应获取用户列表。
    优先使用 API 拦截数据，兜底用 DOM 提取（过滤导航链接）。
    """
    search_url = f"https://www.douyin.com/search/{cfg.search_keyword}?type=user"
    all_users: list[dict] = []
    seen: set[str] = set()

    # ★ 先注册 API 拦截器（必须在导航之前）
    api_captured = await intercept_search_api(page)

    log.info("正在搜索「%s」博主…", cfg.search_keyword)

    # 先访问首页 warm up
    await page.goto("https://www.douyin.com", wait_until="domcontentloaded", timeout=30000)
    await random_sleep(*cfg.delay_long)

    # 导航到搜索页
    await page.goto(search_url, wait_until="domcontentloaded", timeout=60000)
    await random_sleep(*cfg.delay_long)

    log.info("  当前 URL: %s", page.url)
    log.info("  页面标题: %s", await page.title())

    # 检查是否需要手动验证（轮询直到验证消失）
    try:
        body_text = await page.text_content("body", timeout=5000) or ""
    except Exception:
        body_text = ""
    if "验证" in body_text:
        log.warning("检测到验证提示，请在浏览器中手动完成验证（等待 90 秒）…")
        for i in range(90):
            if _shutdown_flag:
                break
            await asyncio.sleep(1)
            if i % 15 == 0 and i > 0:
                log.info("  仍在等待验证… (%ds)", i)
            try:
                new_text = await page.text_content("body", timeout=2000) or ""
                if "验证" not in new_text:
                    log.info("  ✓ 验证似乎已通过，继续…")
                    break
            except Exception:
                pass

    # 点击「用户」标签
    log.info("  点击「用户」标签…")
    clicked = await page.evaluate("""() => {
        // 先看 URL 是否已经在用户 tab
        if (window.location.href.includes('type=user')) {
            // 找高亮的用户标签点击确保激活
            const tabs = document.querySelectorAll('[class*="tab"], [class*="Tab"], [role="tab"], span, div');
            for (const tab of tabs) {
                if (tab.textContent.trim() === '用户' && tab.children.length <= 1 && tab.offsetParent !== null) {
                    tab.click();
                    return 'clicked user tab (url already type=user)';
                }
            }
        }
        // 全域搜索
        const candidates = [];
        document.querySelectorAll('*').forEach(el => {
            if (el.textContent.trim() === '用户' && el.children.length <= 1 && el.offsetParent !== null) {
                const rect = el.getBoundingClientRect();
                candidates.push({ el: el, top: rect.top, x: rect.x + rect.width/2, y: rect.y + rect.height/2 });
            }
        });
        candidates.sort((a, b) => b.top - a.top);
        if (candidates[0] && candidates[0].el) {
            candidates[0].el.click();
            return 'clicked at top=' + Math.round(candidates[0].top);
        }
        return 'no candidates';
    }""")
    log.info("  %s", clicked)
    await random_sleep(*cfg.delay_medium)

    # 滚动加载，让页面发出更多 API 请求
    for i in range(cfg.scroll_times):
        if _shutdown_flag:
            break
        await page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
        await random_sleep(*cfg.delay_medium)
        if (i + 1) % 10 == 0:
            log.info("  滚动加载 %d/%d…", i + 1, cfg.scroll_times)

    # ── 方案 A: 优先使用 API 拦截到的数据 ──
    if api_captured:
        users_from_api = _extract_users_from_api(api_captured)
        log.info("  API 拦截到 %d 个用户", len(users_from_api))
        for u in users_from_api:
            sid = u.get("sec_user_id", "")
            if sid and sid not in seen and not _is_nav_link(sid, u.get("nickname", "")):
                seen.add(sid)
                all_users.append(u)

    if all_users:
        log.info("  ✓ 共提取到 %d 个不重复用户（来自 API）", len(all_users))
        return all_users

    # ── 方案 B: API 没拿到数据，从 DOM 提取（严格过滤导航链接） ──
    log.info("  API 未捕获到数据，从页面 DOM 提取…")

    # 尝试从 script 标签的 SSR 数据中提取
    ssr_data = await page.evaluate("""() => {
        const scripts = document.querySelectorAll('script');
        for (const s of scripts) {
            const text = s.textContent || '';
            if (text.includes('"sec_uid"') && text.includes('"nickname"')) {
                const idx = text.indexOf('"sec_uid"');
                return text.slice(Math.max(0, idx - 200), idx + 2000);
            }
            if (text.includes('"user_list"')) {
                const idx = text.indexOf('"user_list"');
                return text.slice(Math.max(0, idx - 200), idx + 10000);
            }
        }
        return null;
    }""")
    if ssr_data:
        log.info("  SSR 数据片段长度: %d 字符", len(ssr_data))
        # 尝试从中提取 sec_uid
        for m in re.finditer(r'"sec_uid"\s*:\s*"([^"]+)"', ssr_data):
            sid = m.group(1)
            if sid and sid not in seen and not _is_nav_link(sid, ""):
                seen.add(sid)
                # 尝试获取对应的昵称
                nick_match = re.search(
                    rf'"sec_uid"\s*:\s*"{re.escape(sid)}".*?"nickname"\s*:\s*"([^"]*)"',
                    ssr_data, re.DOTALL
                )
                nickname = nick_match.group(1) if nick_match else sid
                all_users.append({
                    "sec_user_id": sid,
                    "nickname": nickname,
                    "follower_count": 0,
                })

    if all_users:
        log.info("  ✓ 共提取到 %d 个不重复用户（来自 SSR）", len(all_users))
        return all_users

    # ── 方案 C: 最后兜底 — 从可见 DOM 收集用户链接 ──
    log.info("  SSR 也无数据，从可见 DOM 元素提取…")
    user_links_data = await page.evaluate("""() => {
        const result = [];
        const links = document.querySelectorAll('a[href*="/user/"]');
        for (const a of links) {
            const href = a.getAttribute('href') || '';
            // 排除空链接和 # 开头的
            if (href.startsWith('#') || href === '//www.douyin.com/user/self') continue;
            // 提取 sec_uid
            const m = href.match(/\\/user\\/([^\\/?\\s#]+)/);
            if (!m) continue;
            const uid = m[1];
            // 排除 self 和短 id
            if (uid === 'self' || uid.length < 5) continue;
            // 排除不可见元素
            if (a.offsetParent === null) continue;
            const rect = a.getBoundingClientRect();
            if (rect.width < 20 || rect.height < 20) continue;
            // 看父级上下文
            let card = a.closest('[class*="card"], [class*="Card"], [class*="item"], [class*="Item"], li, [class*="user"], [class*="User"]');
            let containerText = (card || a.parentElement)?.textContent?.trim()?.slice(0, 300) || '';
            result.push({
                uid: uid,
                nickname: (a.textContent || '').trim().slice(0, 50),
                containerText: containerText
            });
        }
        return result.slice(0, 200);
    }""")

    log.info("  DOM 提取到 %d 个用户链接", len(user_links_data))

    for item in user_links_data:
        uid = item.get("uid", "")
        nick = item.get("nickname", "")
        if not uid or uid in seen:
            continue
        if _is_nav_link(uid, nick):
            continue

        ctext = item.get("containerText", "")
        # 尝试从上下文中解析粉丝数
        fans_match = re.search(r"粉丝[:\s]*([\d.]+[万亿]?)", ctext)
        follower_count = 0
        if fans_match:
            follower_count = int(parse_fans_num(fans_match.group(1)))

        seen.add(uid)
        all_users.append({
            "sec_user_id": uid,
            "nickname": nick or uid,
            "follower_count": follower_count,
        })

    log.info("  ✓ 共提取到 %d 个不重复用户（来自 DOM）", len(all_users))
    return all_users


async def get_user_videos_via_browser(context: BrowserContext, sec_user_id: str, count: int) -> list[dict]:
    """通过浏览器访问博主主页，拦截作品 API 响应获取视频数据"""
    page = await context.new_page()
    try:
        user_url = f"https://www.douyin.com/user/{sec_user_id}"
        captured = await intercept_user_posts_api(page)

        await page.goto(user_url, wait_until="domcontentloaded", timeout=30000)
        await random_sleep(*cfg.delay_medium)

        # 滚动几下触发 API 加载
        for _ in range(3):
            await page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
            await asyncio.sleep(1.5)
            if captured:
                break

        # 等待 API 响应（最多等 15 秒）
        for _ in range(15):
            if captured:
                break
            await asyncio.sleep(1)

        if captured:
            videos = _extract_videos_from_api(captured)
            return videos[:count]
        else:
            log.debug("  未捕获到作品 API 响应 (%s)", sec_user_id[:12])
            return []

    finally:
        await page.close()


# ==================== 主流程 ====================

async def main() -> None:
    start_time = time.time()
    all_data: list[dict] = []
    processed_count = 0

    log.info("=" * 50)
    log.info("抖音视频爬虫（Playwright + API 混合版 v2）")
    log.info("  headless=%s | 关键词: %s | TOP: %d | 每人: %d 视频",
             cfg.headless, cfg.search_keyword, cfg.top_author_num, cfg.video_per_author)
    log.info("=" * 50)

    async with async_playwright() as p:
        # ── 决定 Chrome 用户数据目录 ──
        system_chrome_dir = os.path.expandvars(
            r"%LOCALAPPDATA%\Google\Chrome\User Data"
        )

        if cfg.copy_chrome_profile and os.path.isdir(system_chrome_dir):
            cfg.chrome_profile_dir = _copy_chrome_profile(system_chrome_dir)
            log.info("使用复制的 Chrome 配置文件（避免锁冲突）")
        elif os.path.isdir(system_chrome_dir):
            cfg.chrome_profile_dir = system_chrome_dir
            log.info("直接使用系统 Chrome 配置文件")
        else:
            cfg.chrome_profile_dir = None
            log.warning("未找到系统 Chrome 配置文件，将使用无登录状态")

        # ── 启动浏览器 ──
        launch_args = [
            "--disable-blink-features=AutomationControlled",
            "--mute-audio",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-features=TranslateUI",
            "--disable-extensions",
        ]

        if cfg.chrome_profile_dir:
            try:
                log.info("正在启动 Chromium（使用用户数据: %s）…",
                         os.path.basename(cfg.chrome_profile_dir))
                context = await p.chromium.launch_persistent_context(
                    user_data_dir=cfg.chrome_profile_dir,
                    headless=cfg.headless,
                    user_agent=cfg.user_agent,
                    viewport={"width": cfg.viewport_width, "height": cfg.viewport_height},
                    args=launch_args,
                )
                log.info("✓ 已启动浏览器（带用户数据）")
            except Exception as e:
                log.warning("无法使用用户数据启动: %s，使用内置 Chromium…", str(e)[:80])
                browser = await p.chromium.launch(
                    headless=cfg.headless,
                    args=launch_args + ["--no-sandbox", "--disable-dev-shm-usage"],
                )
                context = await browser.new_context(
                    user_agent=cfg.user_agent,
                    viewport={"width": cfg.viewport_width, "height": cfg.viewport_height},
                )
        else:
            browser = await p.chromium.launch(
                headless=cfg.headless,
                args=launch_args + ["--no-sandbox", "--disable-dev-shm-usage"],
            )
            context = await browser.new_context(
                user_agent=cfg.user_agent,
                viewport={"width": cfg.viewport_width, "height": cfg.viewport_height},
            )

        # ── 注入反检测 JS ──
        await context.add_init_script(STEALTH_JS)
        log.info("✓ 已注入反检测脚本")

        search_page: Page = await context.new_page()

        # ── 阶段 1: 搜索博主 ──
        log.info("\n[阶段 1/4] 搜索「%s」博主…", cfg.search_keyword)
        try:
            raw_users = await search_users_via_browser(search_page)
        finally:
            await search_page.close()

        if _shutdown_flag:
            log.warning("用户中断")
            await context.close()
            return

        if not raw_users:
            log.error("未搜索到任何博主！请确认:\n"
                      "  1. 浏览器中是否已登录抖音\n"
                      "  2. 是否手动完成了验证码\n"
                      "  3. 关键词是否合理（当前: %s）", cfg.search_keyword)
            await context.close()
            return

        # 按粉丝数排序取 TOP N
        raw_users.sort(key=lambda x: x.get("follower_count", 0), reverse=True)
        top_authors = raw_users[:cfg.top_author_num]

        log.info("共 %d 位博主，取 TOP%d", len(raw_users), cfg.top_author_num)
        for rank, a in enumerate(top_authors[:10], 1):
            log.info("  #%d %s — 粉丝 %s",
                     rank, a.get("nickname", "?"), f"{a.get('follower_count', 0):,}")

        if len(top_authors) == 1:
            log.warning("⚠ 只搜到 1 位博主，很可能是自身账号或导航链接未被完全过滤")
            log.warning("  建议检查: 1) 是否已完成验证  2) Chrome 是否已登录抖音")

        # ── 阶段 2: 获取博主视频 ──
        log.info("\n[阶段 2/4] 获取博主视频（并发=%d）…", cfg.max_concurrent_videos)
        semaphore = asyncio.Semaphore(cfg.max_concurrent_videos)

        async def process_author(author: dict, idx: int) -> tuple[int, list[dict]]:
            if _shutdown_flag:
                return idx, []

            sid = author.get("sec_user_id", "")
            name = author.get("nickname", "?")

            async with semaphore:
                try:
                    videos = await get_user_videos_via_browser(context, sid, cfg.video_per_author)
                except Exception as e:
                    log.error("[%d/%d] %s 视频获取失败: %s", idx, cfg.top_author_num, name, str(e)[:80])
                    videos = []

            rows = []
            fan_display = _fmt_fans(author.get("follower_count", 0))
            for v in videos:
                rows.append({
                    "博主昵称": name,
                    "粉丝数量": fan_display,
                    "粉丝数值": author.get("follower_count", 0),
                    "博主主页": f"https://www.douyin.com/user/{sid}",
                    "视频封面标题": v.get("视频封面标题", ""),
                    "视频网页链接": v.get("视频网页链接", ""),
                    "视频完整发布文案": v.get("视频完整发布文案", ""),
                    "视频话题标签": v.get("视频话题标签", ""),
                    "点赞数": v.get("点赞数", "0"),
                    "评论数": v.get("评论数", "0"),
                    "收藏数": v.get("收藏数", "0"),
                    "转发数": v.get("转发数", "0"),
                    "发布时间": v.get("发布时间", ""),
                    "播放数": v.get("播放数", "0"),
                })

            log.info("[%d/%d] %s | 粉丝 %s | ✓ %d 条视频",
                     idx, cfg.top_author_num, name, fan_display, len(rows))
            return idx, rows

        def _fmt_fans(count: int) -> str:
            if count >= 100_000_000:
                return f"{count / 100_000_000:.2f}亿"
            if count >= 10_000:
                return f"{count / 10_000:.1f}万"
            return str(count)

        tasks = [process_author(a, i + 1) for i, a in enumerate(top_authors)]
        results = await asyncio.gather(*tasks)
        results.sort(key=lambda x: x[0])

        for idx, rows in results:
            all_data.extend(rows)
            processed_count = idx
            if idx % cfg.autosave_every == 0 and all_data:
                autosave_name = (
                    f"{cfg.autosave_prefix}_{cfg.search_keyword}_"
                    f"已采集{idx}位博主_{len(all_data)}条视频.xlsx"
                )
                save_to_excel(all_data, autosave_name)

        await context.close()

    # ── 保存原始数据 ──
    if all_data:
        save_to_excel(all_data, cfg.output_raw_excel)
        log.info("原始数据已保存 → %s", cfg.output_raw_excel)
    else:
        log.warning("未采集到任何数据")
        return

    # ════════════════════════════════════════════════════════
    # 阶段 3/4: AI 观点分析
    # ════════════════════════════════════════════════════════
    log.info("\n[阶段 3/4] 分析视频内容，提取财经观点…")
    opinions: list[dict] = []

    for i, row in enumerate(all_data, 1):
        desc = row.get("视频完整发布文案", "")
        tags = row.get("视频话题标签", "")
        nickname = row.get("博主昵称", "")
        follower_raw = row.get("粉丝数值", 0)
        video_url = row.get("视频网页链接", "")
        publish_time = row.get("发布时间", "")

        result = analyze_video_content(
            desc=desc,
            tags=tags,
            nickname=nickname,
            follower_count=follower_raw,
            video_url=video_url,
            publish_time=publish_time,
        )
        opinions.append(result)

        if i % 20 == 0:
            log.info("  已分析 %d/%d 条视频…", i, len(all_data))

    # 保存观点分析结果
    save_to_excel(opinions, cfg.output_excel)
    log.info("观点分析已保存 → %s (%d 条)", cfg.output_excel, len(opinions))

    # ════════════════════════════════════════════════════════
    # 阶段 4/4: 观点汇总
    # ════════════════════════════════════════════════════════
    log.info("\n[阶段 4/4] 汇总观点…")
    summaries = aggregate_opinions(opinions)

    if summaries:
        # 先收集有数据的 sheet
        sheet_config = [
            ("按股票汇总", "by_stock"),
            ("按板块汇总", "by_sector"),
            ("最受关注TOP20", "top_concern"),
            ("一致看多", "bullish_consensus"),
            ("一致看空", "bearish_consensus"),
            ("最多分歧", "most_divergent"),
        ]
        sheets_to_write = []
        for sheet_name, key in sheet_config:
            df = summaries.get(key)
            if df is not None and len(df) > 0:
                sheets_to_write.append((sheet_name, df))

        if sheets_to_write:
            # 用 ExcelWriter 把多个 sheet 写入同一个文件
            with pd.ExcelWriter(cfg.output_opinion_excel, engine="openpyxl") as writer:
                for sheet_name, df in sheets_to_write:
                    df.to_excel(writer, sheet_name=sheet_name, index=False)
            log.info("观点汇总已保存 → %s", cfg.output_opinion_excel)
        else:
            log.warning("观点汇总无数据（视频文案中未匹配到词典中的股票名），跳过汇总文件")

        # 打印摘要
        df_stock = summaries.get("by_stock")
        if df_stock is not None and len(df_stock) > 0:
            log.info("  涉及股票: %d 只", len(df_stock))
            total_bull = df_stock["看多人数"].sum()
            total_bear = df_stock["看空人数"].sum()
            total_neut = df_stock["中性人数"].sum()
            log.info("  看多: %d | 看空: %d | 中性: %d", total_bull, total_bear, total_neut)

        df_bull = summaries.get("bullish_consensus")
        if df_bull is not None and len(df_bull) > 0:
            bull_names = "、".join(df_bull["股票名称"].head(5).tolist())
            log.info("  一致看多 TOP5: %s", bull_names)

        df_bear = summaries.get("bearish_consensus")
        if df_bear is not None and len(df_bear) > 0:
            bear_names = "、".join(df_bear["股票名称"].head(5).tolist())
            log.info("  一致看空 TOP5: %s", bear_names)

        df_div = summaries.get("most_divergent")
        if df_div is not None and len(df_div) > 0:
            div_names = "、".join(df_div["股票名称"].head(5).tolist())
            log.info("  最多分歧 TOP5: %s", div_names)

    elapsed = time.time() - start_time
    unique_authors = len(set(d.get("博主昵称", "") for d in all_data))
    unique_stocks = len(summaries.get("by_stock", pd.DataFrame()))
    log.info("\n========== 采集完成 ==========\n"
             "  博主数: %d | 视频数: %d | 涉及股票: %d | 耗时: %.1f 分钟\n"
             "  原始数据: %s\n"
             "  观点分析: %s\n"
             "  观点汇总: %s",
             unique_authors, len(all_data), unique_stocks, elapsed / 60,
             cfg.output_raw_excel, cfg.output_excel, cfg.output_opinion_excel)

    # 清理临时 Chrome 配置目录
    if cfg.copy_chrome_profile and cfg.chrome_profile_dir:
        tmp_root = os.path.join(os.environ.get("TEMP", os.path.expanduser("~")),
                                "douyin_chrome_profile")
        if cfg.chrome_profile_dir == tmp_root and os.path.exists(tmp_root):
            try:
                shutil.rmtree(tmp_root, ignore_errors=True)
                log.info("已清理临时 Chrome 配置目录")
            except Exception:
                pass


if __name__ == "__main__":
    asyncio.run(main())
