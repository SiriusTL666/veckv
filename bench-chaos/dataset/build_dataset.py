"""Rebuild the bundled demo corpus (corpus.jsonl) from real, openly licensed sources.

* English: arXiv paper abstracts (arXiv metadata is CC0) found by course-topic queries.
* Chinese: paragraphs of zh.wikipedia.org articles on the same topics (CC BY-SA 4.0, attributed).

Every document carries metadata {author, year, category, chapter, ...}; `chapter` maps the topic onto
the course chapters (1 概述 ... 8 容错). Standard library only; needs internet (and a proxy where
Wikipedia is blocked):  python build_dataset.py --proxy http://127.0.0.1:7897
The committed corpus.jsonl was produced by this script, so seeding never needs the network.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

HERE = Path(__file__).resolve().parent
CHAPTERS = {1: "第1章 概述", 2: "第2章 体系结构", 3: "第3章 进程", 4: "第4章 通信", 5: "第5章 命名",
            6: "第6章 同步", 7: "第7章 一致性与复制", 8: "第8章 容错"}
CATEGORY_CHAPTER = {
    "overview": 1, "cloud": 1, "middleware": 1,
    "architecture": 2, "p2p": 2, "microservices": 2, "mapreduce": 2, "dfs": 2, "storage": 2, "vector-search": 2,
    "process": 3, "virtualization": 3, "scheduling": 3, "load-balancing": 3,
    "rpc": 4, "messaging": 4, "gossip": 4,
    "naming": 5, "dht": 5, "consistent-hashing": 5, "sharding": 5, "id-generation": 5,
    "clock": 6, "election": 6, "mutex": 6, "deadlock": 6,
    "consistency": 7, "replication": 7, "raft": 7, "paxos": 7, "consensus": 7,
    "fault-tolerance": 8, "byzantine": 8, "transaction": 8, "recovery": 8,
}

# (category, arXiv query). Earlier topics win when one paper matches several queries.
ARXIV_TOPICS = [
    ("raft", 'abs:raft AND abs:consensus'),
    ("paxos", 'abs:paxos'),
    ("byzantine", '(abs:"byzantine fault tolerance" OR abs:"byzantine consensus")'),
    ("consensus", '(ti:consensus AND cat:cs.DC)'),
    ("replication", '(abs:"state machine replication" OR abs:"primary-backup" OR abs:"chain replication")'),
    ("consistency", '(abs:"eventual consistency" OR abs:linearizability OR abs:"causal consistency")'),
    ("transaction", '(abs:"two-phase commit" OR abs:"distributed transactions")'),
    ("storage", '(abs:"key-value store" AND cat:cs.DC)'),
    ("vector-search", '(abs:"approximate nearest neighbor" OR abs:"vector database" OR abs:HNSW)'),
    ("consistent-hashing", '(abs:"consistent hashing" OR abs:"distributed hash table")'),
    ("clock", '(abs:"clock synchronization" OR abs:"logical clocks" OR abs:"vector clocks")'),
    ("election", 'abs:"leader election"'),
    ("mutex", '(abs:"mutual exclusion" AND cat:cs.DC)'),
    ("deadlock", '(abs:deadlock AND cat:cs.DC)'),
    ("fault-tolerance", '((abs:"failure detector" OR abs:"fault tolerance") AND cat:cs.DC)'),
    ("fault-tolerance", '((abs:"split brain" OR abs:"split-brain" OR abs:"network partition") AND cat:cs.DC)'),
    ("recovery", '((abs:"write-ahead log" OR abs:checkpointing OR abs:"crash recovery") AND cat:cs.DC)'),
    ("load-balancing", '(abs:"load balancing" AND cat:cs.DC)'),
    ("scheduling", '(abs:"task scheduling" AND cat:cs.DC)'),
    ("rpc", '(abs:"remote procedure call" OR abs:gRPC)'),
    ("messaging", '(abs:"message queue" OR abs:Kafka OR abs:"publish/subscribe")'),
    ("gossip", '(abs:gossip AND cat:cs.DC)'),
    ("dfs", 'abs:"distributed file system"'),
    ("mapreduce", '(abs:MapReduce OR abs:"Apache Spark")'),
    ("microservices", '(abs:microservices AND cat:cs.DC)'),
    ("sharding", '((abs:sharding OR abs:"data partitioning") AND (cat:cs.DB OR cat:cs.DC))'),
    ("cloud", '(abs:"cloud computing" AND cat:cs.DC)'),
]

# (category, [zh.wikipedia article titles]); missing titles are skipped.
WIKI_TOPICS = [
    ("overview", ["分布式计算", "中间件", "并行计算", "计算机集群|集群"]),
    ("cloud", ["云计算", "网格计算", "边缘计算"]),
    ("architecture", ["客户端-服务器", "主从模式|主从式架构", "面向服务的架构"]),
    ("p2p", ["对等网络", "覆盖网络", "BitTorrent"]),
    ("microservices", ["微服务|微服務"]),
    ("mapreduce", ["MapReduce", "Apache Hadoop", "Apache Spark", "Apache Flink"]),
    ("dfs", ["分布式文件系统", "Google文件系统|Google檔案系統", "集群文件系统", "分布式块存储"]),
    ("storage", ["键-值数据库|键-值存储", "NoSQL", "分布式数据库", "Bigtable", "Redis", "Cassandra"]),
    ("vector-search", ["最近邻搜索", "向量数据库", "余弦相似性", "最小哈希", "词嵌入", "倒排索引"]),
    ("process", ["进程", "线程", "多线程"]),
    ("virtualization", ["虚拟化", "Docker", "Kubernetes", "操作系统级虚拟"]),
    ("load-balancing", ["负载均衡"]),
    ("scheduling", ["调度 (计算机)"]),
    ("rpc", ["远程过程调用", "gRPC", "Protocol Buffers"]),
    ("messaging", ["消息队列", "Kafka", "发布/订阅", "RabbitMQ"]),
    ("naming", ["域名系统", "通用唯一识别码"]),
    ("dht", ["分布式哈希表|分散式雜湊表"]),
    ("consistent-hashing", ["一致哈希"]),
    ("clock", ["网络时间协议|網絡時間協議", "时钟同步", "莱斯利·兰波特"]),
    ("election", ["霸道选举算法"]),
    ("mutex", ["互斥锁", "分布式锁", "互斥"]),
    ("deadlock", ["死锁", "银行家算法"]),
    ("consistency", ["最终一致性", "CAP定理", "线性一致性", "内存一致性模型"]),
    ("replication", ["无冲突复制数据类型"]),
    ("raft", ["Raft"]),
    ("paxos", ["Paxos算法"]),
    ("consensus", ["共识机制|共識機制", "Apache ZooKeeper"]),
    ("byzantine", ["拜占庭将军问题", "拜占庭容错|拜占庭容錯"]),
    ("transaction", ["二阶段提交", "三阶段提交", "ACID", "数据库事务", "X/Open XA", "多版本并发控制"]),
    ("fault-tolerance", ["容错计算机系统", "故障转移", "高可用性", "高可用性集群", "RAID"]),
    ("recovery", ["预写式日志", "应用程序检查点"]),
]
_SKIP_SECTIONS = ("参见", "参考", "外部链接", "注释", "延伸阅读", "相关条目", "脚注", "书目", "注解", "引用")


USER_AGENT = "VecKV-course-dataset/1.0 (https://github.com/SiriusTL666/veckv; XJTU distributed systems course)"
CACHE: Path | None = None


def fetch(url: str, opener: urllib.request.OpenerDirector, retries: int = 6, pause: float = 0.0) -> bytes:
    """GET with an on-disk cache, polite pacing and Retry-After aware backoff."""
    cached = CACHE / hashlib.sha256(url.encode()).hexdigest() if CACHE else None
    if cached and cached.exists():
        return cached.read_bytes()
    for attempt in range(retries):
        try:
            request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with opener.open(request, timeout=60) as response:
                body = response.read()
            if cached:
                cached.write_bytes(body)
            time.sleep(pause)
            return body
        except urllib.error.HTTPError as exc:
            if attempt == retries - 1 or exc.code not in (429, 500, 502, 503, 504):
                raise
            wait = float(exc.headers.get("Retry-After") or 10 * (attempt + 1))
        except (urllib.error.URLError, TimeoutError) as exc:
            if attempt == retries - 1:
                raise
            wait = 5 * (attempt + 1)
        print(f"  retry {attempt + 1} in {wait:.0f}s", file=sys.stderr)
        time.sleep(min(wait, 120))
    raise RuntimeError("unreachable")


def arxiv_docs(opener, per_topic: int) -> list[dict]:
    ns = {"a": "http://www.w3.org/2005/Atom"}
    seen: set[str] = set()
    docs: list[dict] = []
    for category, query in ARXIV_TOPICS:
        params = urllib.parse.urlencode({"search_query": query, "start": 0, "max_results": per_topic,
                                         "sortBy": "relevance"})
        root = ET.fromstring(fetch("https://export.arxiv.org/api/query?" + params, opener, pause=3.2))
        added = 0
        for entry in root.findall("a:entry", ns):
            arxiv_id = entry.findtext("a:id", "", ns).rsplit("/abs/", 1)[-1].split("v")[0]
            title = " ".join(entry.findtext("a:title", "", ns).split())
            abstract = " ".join(entry.findtext("a:summary", "", ns).split())
            authors = [a.findtext("a:name", "", ns).strip() for a in entry.findall("a:author", ns)]
            if not arxiv_id or arxiv_id in seen or len(abstract) < 200 or not authors:
                continue
            seen.add(arxiv_id)
            added += 1
            docs.append({
                "doc_id": "arxiv-" + arxiv_id.replace("/", "_"),
                "text": f"{title}. {abstract}",
                "metadata": {
                    "author": authors[0] + (" et al." if len(authors) > 1 else ""),
                    "year": int(entry.findtext("a:published", "0000", ns)[:4]),
                    "category": category, "chapter": CATEGORY_CHAPTER[category],
                    "chapter_name": CHAPTERS[CATEGORY_CHAPTER[category]],
                    "title": title, "lang": "en", "source": "arXiv",
                    "url": f"https://arxiv.org/abs/{arxiv_id}", "license": "CC0-1.0 (arXiv metadata)",
                },
            })
        print(f"arXiv {category:<20} +{added}")  # fetch() paces arXiv at one request per 3 s
    return docs


def split_paragraphs(extract: str, max_chars: int) -> list[tuple[str, str]]:
    """(section, paragraph) pairs; short lines are merged, long ones cut at sentence ends."""
    section, pieces, buffer = "", [], ""

    def flush() -> None:
        nonlocal buffer
        text = buffer.strip()
        while len(text) > max_chars:
            cut = max(text.rfind("。", 0, max_chars), text.rfind("；", 0, max_chars))
            cut = cut + 1 if cut > max_chars // 3 else max_chars
            pieces.append((section, text[:cut].strip()))
            text = text[cut:].strip()
        if len(text) >= 60:
            pieces.append((section, text))
        buffer = ""

    for line in extract.splitlines():
        line = line.strip()
        heading = re.fullmatch(r"=+\s*(.*?)\s*=+", line)
        if heading:
            flush()
            section = heading.group(1)
            continue
        if not line or any(section.startswith(s) for s in _SKIP_SECTIONS):
            continue
        buffer = f"{buffer}{line}" if buffer else line
        if len(buffer) >= 160:
            flush()
    flush()
    return pieces


def wiki_page(opener, choices: str) -> tuple[str, dict] | None:
    """First existing article among `a|b|c` alternatives, with its simplified-Chinese extract."""
    for title in choices.split("|"):
        params = urllib.parse.urlencode({
            "action": "query", "prop": "extracts|revisions|info", "rvprop": "timestamp", "inprop": "url",
            "explaintext": 1, "exsectionformat": "wiki", "titles": title, "format": "json",
            "variant": "zh-cn", "redirects": 1})
        data = json.loads(fetch("https://zh.wikipedia.org/w/api.php?" + params, opener, pause=1.5))
        page = next(iter(data["query"]["pages"].values()))
        if "missing" not in page and page.get("extract"):
            return title, page
    return None


def wiki_docs(opener, per_article: int, max_chars: int) -> list[dict]:
    docs: list[dict] = []
    seen_pages: set[int] = set()
    for category, titles in WIKI_TOPICS:
        for choices in titles:
            found = wiki_page(opener, choices)
            if found is None or found[1]["pageid"] in seen_pages:
                print(f"zhwiki {choices:<20} skipped")
                continue
            title, page = found
            seen_pages.add(page["pageid"])
            year = int(page["revisions"][0]["timestamp"][:4])
            paragraphs = split_paragraphs(page["extract"], max_chars)[:per_article]
            # Canonical titles may be stored in traditional script; show the simplified title we asked for.
            name = page["title"] if page["title"] == title else title.split(" (")[0]
            for index, (section, paragraph) in enumerate(paragraphs):
                head = f"{name}（{section}）" if section else name
                docs.append({
                    "doc_id": f"zhwiki-{page['pageid']}-{index:02d}",
                    "text": f"{head}：{paragraph}",
                    "metadata": {
                        "author": "维基百科贡献者", "year": year,
                        "category": category, "chapter": CATEGORY_CHAPTER[category],
                        "chapter_name": CHAPTERS[CATEGORY_CHAPTER[category]],
                        "title": name, "section": section or "导言", "lang": "zh",
                        "source": "Wikipedia", "url": page["fullurl"], "license": "CC BY-SA 4.0",
                    },
                })
            print(f"zhwiki {name:<20} +{len(paragraphs)}")
    return docs


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--proxy", default="", help="HTTP(S) proxy, e.g. http://127.0.0.1:7897")
    parser.add_argument("--arxiv-per-topic", type=int, default=45)
    parser.add_argument("--wiki-per-article", type=int, default=14)
    parser.add_argument("--max-chars", type=int, default=600)
    parser.add_argument("--out", type=Path, default=HERE / "corpus.jsonl")
    parser.add_argument("--cache-dir", type=Path, default=Path.home() / ".cache" / "veckv-dataset",
                        help="raw API responses are cached here so reruns do not hit the APIs again")
    args = parser.parse_args()
    global CACHE
    CACHE = args.cache_dir
    CACHE.mkdir(parents=True, exist_ok=True)
    handlers = [urllib.request.ProxyHandler({"http": args.proxy, "https": args.proxy})] if args.proxy else []
    opener = urllib.request.build_opener(*handlers)

    docs = wiki_docs(opener, args.wiki_per_article, args.max_chars) + arxiv_docs(opener, args.arxiv_per_topic)
    docs.sort(key=lambda d: d["doc_id"])
    with args.out.open("w", encoding="utf-8", newline="\n") as handle:
        for doc in docs:
            handle.write(json.dumps(doc, ensure_ascii=False) + "\n")
    langs = {lang: sum(d["metadata"]["lang"] == lang for d in docs) for lang in ("zh", "en")}
    print(f"wrote {len(docs)} documents to {args.out} {langs}")


if __name__ == "__main__":
    main()
