#!/usr/bin/env python3
"""
filter_engine.py – Smart Filter Engine v8.0 (RENDER EDITION)
Architecture: Prefilter + Fast Path + Fuzzy Path + Bloom Filter + Sharded Cache + Trie + TTLCache
"""

from __future__ import annotations

import asyncio
import hashlib
import math
import re
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Dict, Final, List, Optional, Set, Tuple

from cachetools import TTLCache
from loguru import logger

from config import (
    CFG,
    KEYWORDS,
    InputSanitizer,
    PHONE_PATTERN,
    URL_PATTERN,
    EMAIL_PATTERN,
    EMOJI_PATTERN,
    WS_PATTERN,
)

# ── Optional libraries ────────────────────────────────────────────────────────
try:
    from rapidfuzz import fuzz, process as rf_process
    RAPIDFUZZ_AVAILABLE = True
except ImportError:
    RAPIDFUZZ_AVAILABLE = False
    logger.warning("rapidfuzz not installed - fuzzy matching disabled")

try:
    from langdetect import detect
    LANGDETECT_AVAILABLE = True
except ImportError:
    LANGDETECT_AVAILABLE = False

try:
    from pyarabic import araby
    PYARABIC_AVAILABLE = True
except ImportError:
    PYARABIC_AVAILABLE = False


# =============================================================================
# FilterResult (lightweight slots)
# =============================================================================
@dataclass(slots=True)
class FilterResult:
    valid: bool = False
    reason: str = ""
    keyword: Optional[str] = None
    score: int = 0
    match_score: float = 0.0
    spam_score: float = 0.0
    language: str = "unknown"
    lang_conf: float = 0.0
    word_count: int = 0
    context_boost: int = 0
    indirect: bool = False
    urgent: bool = False
    context_type: str = "general"
    context_confidence: float = 0.5
    analysis_time_ms: float = 0.0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "valid": self.valid,
            "reason": self.reason,
            "keyword": self.keyword,
            "score": self.score,
            "match_score": self.match_score,
            "spam_score": self.spam_score,
            "language": self.language,
            "lang_conf": self.lang_conf,
            "word_count": self.word_count,
            "context_boost": self.context_boost,
            "indirect": self.indirect,
            "urgent": self.urgent,
            "context_type": self.context_type,
            "context_confidence": self.context_confidence,
            "analysis_time_ms": self.analysis_time_ms,
        }


# =============================================================================
# NEW v8.0: Prefilter – Ultra-fast pre-check before analysis
# =============================================================================
class Prefilter:
    """Ultra-fast initial check to reject obviously invalid messages."""

    @staticmethod
    def check(text: str, min_words: int = 3, max_emojis: int = 5) -> Tuple[bool, str]:
        """
        Returns (accept, reject_reason).
        accept=False means reject immediately.
        """
        if not text or len(text.strip()) < 2:
            return False, "empty_or_too_short"

        # Word count check
        words = text.split()
        if len(words) < min_words:
            return False, f"too_few_words_{len(words)}"

        # Emoji ratio check
        emojis = EMOJI_PATTERN.findall(text)
        if len(emojis) > max_emojis:
            return False, f"too_many_emojis_{len(emojis)}"

        # Arabic ratio check
        arabic_chars = sum(1 for c in text if '\u0600' <= c <= '\u06FF')
        if arabic_chars / max(len(text), 1) < 0.1:
            return False, "low_arabic_ratio"

        return True, "ok"


# =============================================================================
# Optimized Bloom Filter (Thread-Safe)
# =============================================================================
class OptimizedBloomFilter:
    __slots__ = ("_size", "_hash_count", "_bit_array", "_lock", "_hash_cache", "_max_cache")

    def __init__(self, expected_items: int = 100_000, fp_rate: float = 0.001) -> None:
        self._size = self._optimal_size(expected_items, fp_rate)
        self._hash_count = self._optimal_hash_count(self._size, expected_items)
        self._bit_array = bytearray(self._size // 8 + 1)
        self._lock = asyncio.Lock()
        self._hash_cache: Dict[str, List[int]] = {}
        self._max_cache = 10_000

    @staticmethod
    def _optimal_size(n: int, p: float) -> int:
        return max(1024, int(-n * math.log(p) / (math.log(2) ** 2)))

    @staticmethod
    def _optimal_hash_count(m: int, n: int) -> int:
        return max(1, int(m / n * math.log(2)))

    def _hashes(self, item: str) -> List[int]:
        if item in self._hash_cache:
            return self._hash_cache[item]
        h = hashlib.sha256(item.encode()).hexdigest()
        h1, h2 = int(h[:16], 16), int(h[16:32], 16)
        hashes = [(h1 + i * h2) % self._size for i in range(self._hash_count)]
        if len(self._hash_cache) < self._max_cache:
            self._hash_cache[item] = hashes
        return hashes

    async def add(self, item: str) -> None:
        async with self._lock:
            for pos in self._hashes(item):
                self._bit_array[pos // 8] |= 1 << (pos % 8)

    async def contains(self, item: str) -> bool:
        async with self._lock:
            return all(
                self._bit_array[pos // 8] & (1 << (pos % 8))
                for pos in self._hashes(item)
            )

    async def clear(self) -> None:
        async with self._lock:
            self._bit_array = bytearray(self._size // 8 + 1)
            self._hash_cache.clear()


# =============================================================================
# Sharded LRU Cache (16 shards)
# =============================================================================
class ShardedLRUCache:
    def __init__(self, max_size: int = 10_000, ttl: int = 300, shards: int = 16) -> None:
        self._shards: List[OrderedDict] = [OrderedDict() for _ in range(shards)]
        self._max_per_shard = max(1, max_size // shards)
        self._ttl = ttl
        self._shard_locks = [asyncio.Lock() for _ in range(shards)]

    def _idx(self, key: str) -> int:
        return hash(key) % len(self._shards)

    async def get(self, key: str) -> Optional[Dict]:
        i = self._idx(key)
        async with self._shard_locks[i]:
            entry = self._shards[i].get(key)
            if entry:
                val, ts = entry
                if time.time() - ts < self._ttl:
                    self._shards[i].move_to_end(key)
                    return val
                del self._shards[i][key]
        return None

    async def set(self, key: str, value: Dict) -> None:
        i = self._idx(key)
        async with self._shard_locks[i]:
            cache = self._shards[i]
            if key in cache:
                cache.move_to_end(key)
            else:
                while len(cache) >= self._max_per_shard:
                    cache.popitem(last=False)
            cache[key] = (value, time.time())


# =============================================================================
# Trie Index (O(n) text search)
# =============================================================================
class TrieNode:
    __slots__ = ("children", "is_end", "word")

    def __init__(self) -> None:
        self.children: Dict[str, "TrieNode"] = {}
        self.is_end: bool = False
        self.word: Optional[str] = None


class WordTrie:
    def __init__(self, words: Set[str]) -> None:
        self._root = TrieNode()
        self._max_word_len = 0
        self._build(words)

    def _build(self, words: Set[str]) -> None:
        for word in words:
            if not word:
                continue
            node = self._root
            for ch in word:
                if ch not in node.children:
                    node.children[ch] = TrieNode()
                node = node.children[ch]
            node.is_end = True
            node.word = word
            self._max_word_len = max(self._max_word_len, len(word))

    def search_all(self, text: str) -> List[Tuple[str, int]]:
        results: List[Tuple[str, int]] = []
        limit = min(len(text), 1000)
        max_depth = min(self._max_word_len + 1, 60)
        for start in range(limit):
            node = self._root
            for i in range(start, min(start + max_depth, len(text))):
                ch = text[i]
                if ch not in node.children:
                    break
                node = node.children[ch]
                if node.is_end:
                    results.append((node.word, start))  # type: ignore[arg-type]
        return results

    def search_first(self, text: str) -> Optional[str]:
        limit = min(len(text), 1000)
        max_depth = min(self._max_word_len + 1, 60)
        for start in range(limit):
            node = self._root
            for i in range(start, min(start + max_depth, len(text))):
                ch = text[i]
                if ch not in node.children:
                    break
                node = node.children[ch]
                if node.is_end:
                    return node.word
        return None


# =============================================================================
# Main Filter Engine v8.0
# =============================================================================
class EnhancedFilter:
    ARABIC_CHARS: Final[Set[str]] = set("ابتثجحخدذرزسشصضطظعغفقكلمنهويأإؤئآة")
    ARABIC_NORMALIZE: Final[Dict[int, int]] = str.maketrans(
        {"أ": "ا", "إ": "ا", "آ": "ا", "ة": "ه", "ى": "ي", "ئ": "ي", "ؤ": "و"}
    )
    # Patterns stored at class level (compiled once)
    _PATTERNS: Dict[str, re.Pattern] = {
        "phone": PHONE_PATTERN,
        "url": URL_PATTERN,
        "email": EMAIL_PATTERN,
        "emoji": EMOJI_PATTERN,
    }

    def __init__(self) -> None:
        self._build_keyword_sets()

        self._request_trie = WordTrie(self.request_words)
        self._context_trie = WordTrie(self.context_words)
        self._indirect_trie = WordTrie(self.indirect_words)
        self._urgency_trie = WordTrie(self.urgency_words)
        self._ad_trie = WordTrie(self.advertisement_words)
        self._ignore_trie = WordTrie(self.ignore_words)
        self._education_trie = WordTrie(self.education_words)

        self._bloom = OptimizedBloomFilter(CFG.BLOOM_FILTER_SIZE, CFG.BLOOM_FILTER_FP)
        self._cache = ShardedLRUCache(CFG.MAX_CACHE_SIZE, CFG.CACHE_TTL)

        # v8.0: TTLCache for text analysis results
        self._text_cache: TTLCache = TTLCache(maxsize=5000, ttl=300)
        self._cache_lock = asyncio.Lock()

        self._stats: Dict[str, int] = {
            "processed": 0, "valid": 0, "rejected": 0, "spam": 0,
            "cache_hits": 0, "bloom_hits": 0, "fast_path": 0, "fuzzy_path": 0,
            "prefilter_rejected": 0,
        }
        self._stats_lock = asyncio.Lock()

        logger.info(
            "Filter v8.0 ready | request=%d context=%d indirect=%d urgency=%d",
            len(self.request_words),
            len(self.context_words),
            len(self.indirect_words),
            len(self.urgency_words),
        )

    def _build_keyword_sets(self) -> None:
        self.request_words: Set[str] = set(KEYWORDS.get("request", []))
        self.context_words: Set[str] = set(KEYWORDS.get("request_context", []))
        self.indirect_words: Set[str] = set(KEYWORDS.get("indirect_request", []))
        self.urgency_words: Set[str] = set(KEYWORDS.get("urgency", []))
        self.ignore_words: Set[str] = set(KEYWORDS.get("ignore", []))
        self.advertisement_words: Set[str] = set(KEYWORDS.get("advertisement", []))
        self.education_words: Set[str] = set(KEYWORDS.get("education_providers", []))
        self.emoji_advertisement: Set[str] = set(KEYWORDS.get("emoji_advertisement", []))
        self.ad_blockers: Set[str] = set(KEYWORDS.get("ad_blockers", []))
        self.spam_patterns: Set[str] = set(KEYWORDS.get("spam_patterns", []))

        if PYARABIC_AVAILABLE:
            extras: Set[str] = set()
            for w in list(self.request_words):
                if len(w) > 2:
                    try:
                        stripped = araby.strip_tashkeel(w)
                        if stripped != w:
                            extras.add(stripped)
                    except Exception:
                        pass
            self.request_words.update(extras)

    # ── Text Cleaning ──────────────────────────────────────────────────────────
    def _clean(self, text: str) -> str:
        text = WS_PATTERN.sub(" ", text).strip().lower()
        text = text.translate(self.ARABIC_NORMALIZE)
        if PYARABIC_AVAILABLE:
            try:
                text = araby.strip_tashkeel(text)
            except Exception:
                pass
        return text

    def _is_arabic(self, text: str) -> Tuple[bool, float]:
        if not text:
            return False, 0.0
        count = sum(1 for c in text if c in self.ARABIC_CHARS)
        ratio = count / max(len(text), 1)
        if ratio > 0.35:
            return True, ratio
        if ratio < 0.12:
            if LANGDETECT_AVAILABLE:
                try:
                    if detect(text) == "ar":
                        return True, 0.9
                except Exception:
                    pass
            return False, ratio
        if LANGDETECT_AVAILABLE:
            try:
                lang = detect(text)
                return lang == "ar", 0.85 if lang == "ar" else 0.6
            except Exception:
                pass
        return ratio > 0.25, ratio

    # ── Spam Score ────────────────────────────────────────────────────────────
    def _spam_score(self, text: str) -> float:
        score = 0.0
        if self._PATTERNS["phone"].search(text):
            score += 0.3
        if self._PATTERNS["email"].search(text):
            score += 0.2
        url_count = len(self._PATTERNS["url"].findall(text))
        score += min(0.4, url_count * 0.2)
        emoji_count = len(self._PATTERNS["emoji"].findall(text))
        score += min(0.2, emoji_count * 0.04)
        # Excessive repetition (e.g. .....)
        if re.search(r"(.)\1{4,}", text):
            score += 0.15
        return min(score, 1.0)

    # ── Negative List Check ───────────────────────────────────────────────────
    def _is_blocked(self, text: str, result: FilterResult) -> bool:
        for blocker in self.ad_blockers:
            if blocker in text:
                result.reason = "ad_blocker"
                return True
        if self._ignore_trie.search_first(text):
            result.reason = "ignore"
            return True
        if self._ad_trie.search_first(text):
            result.reason = "advertisement"
            return True
        if self._education_trie.search_first(text):
            result.reason = "education_provider"
            return True
        if any(em in text for em in self.emoji_advertisement):
            result.reason = "advertisement_emoji"
            return True
        return False

    # ── v8.0: Optimized Fast Path using search_first ──────────────────────────
    def _fast_path(self, text: str) -> Optional[FilterResult]:
        result = FilterResult()
        if self._is_blocked(text, result):
            return result

        # v8.0: Use search_first for speed (exit early on first match)
        keyword = self._request_trie.search_first(text)
        indirect_match = self._indirect_trie.search_first(text) if not keyword else None

        if not keyword and not indirect_match:
            return None

        score = CFG.SCORE_DIRECT_MATCH if keyword else 0

        # Context boost
        context_matches = self._context_trie.search_all(text)
        context_boost = min(len(context_matches) * 5, CFG.SCORE_CONTEXT_MAX)
        score += context_boost

        # Urgency check
        urgent = bool(self._urgency_trie.search_first(text))
        if urgent:
            score += CFG.SCORE_URGENCY

        if indirect_match:
            keyword = keyword or indirect_match
            score += CFG.SCORE_INDIRECT
            result.indirect = True

        result.valid = score >= CFG.SCORE_MIN_VALID
        result.keyword = keyword
        result.score = score
        result.context_boost = context_boost
        result.urgent = urgent
        result.reason = (
            "keyword_found" if keyword
            else ("indirect_request" if indirect_match else "no_keyword")
        )
        result.context_type = (
            "academic_request" if context_matches
            else ("urgent_request" if urgent else "direct_request")
        )
        result.context_confidence = 0.90 if context_matches else (0.85 if urgent else 0.75)
        return result

    # ── Fuzzy Path ───────────────────────────────────────────────────────────
    def _fuzzy_path(self, text: str, cleaned: str) -> FilterResult:
        result = FilterResult()
        result.word_count = len(cleaned.split())

        if self._is_blocked(cleaned, result):
            return result

        sp = self._spam_score(text)
        result.spam_score = sp
        if sp > CFG.SPAM_SCORE_THRESHOLD:
            result.reason = "high_spam_score"
            return result
        if any(pat in cleaned for pat in self.spam_patterns):
            result.reason = "spam_pattern"
            return result

        best_match: Optional[str] = None
        best_score: float = 0.0

        if RAPIDFUZZ_AVAILABLE and self.request_words:
            try:
                best = rf_process.extractOne(
                    cleaned,
                    list(self.request_words),
                    scorer=fuzz.partial_ratio,
                    score_cutoff=CFG.FUZZY_MATCH_THRESHOLD,
                )
                if best:
                    best_match, best_score, _ = best
            except Exception:
                pass

        if best_match:
            result.valid = True
            result.keyword = best_match
            result.match_score = best_score
            result.score = CFG.SCORE_DIRECT_MATCH
            result.reason = "keyword_fuzzy"
        else:
            indirect_matches = self._indirect_trie.search_all(cleaned)
            if indirect_matches:
                result.valid = True
                result.keyword = indirect_matches[0][0]
                result.score = CFG.SCORE_INDIRECT
                result.indirect = True
                result.reason = "indirect_request"

        context_matches = self._context_trie.search_all(cleaned)
        result.context_boost = min(len(context_matches) * 5, CFG.SCORE_CONTEXT_MAX)
        result.score += result.context_boost

        if self._urgency_trie.search_first(cleaned):
            result.urgent = True
            result.score += CFG.SCORE_URGENCY

        result.valid = result.valid and result.score >= CFG.SCORE_MIN_VALID
        return result

    # ── v8.0: Public API with Prefilter + TTLCache ────────────────────────────
    async def analyze(self, text: str) -> Dict[str, Any]:
        start = time.perf_counter()
        try:
            if len(text) > CFG.MAX_MESSAGE_LENGTH:
                return {"valid": False, "reason": "too_large", "analysis_time_ms": 0.0}

            validated = InputSanitizer.validate_message_text(text)
            if validated is None:
                return {"valid": False, "reason": "invalid_input", "analysis_time_ms": 0.0}

            # v8.0: Prefilter – ultra-fast reject
            if CFG.PREFILTER_ENABLED:
                ok, reason = Prefilter.check(validated, CFG.PREFILTER_MIN_WORDS, CFG.PREFILTER_MAX_EMOJIS)
                if not ok:
                    async with self._stats_lock:
                        self._stats["prefilter_rejected"] += 1
                    return {"valid": False, "reason": reason, "analysis_time_ms": 0.0}

            cleaned = self._clean(validated)
            cache_key = hashlib.blake2b(cleaned.encode(), digest_size=16).hexdigest()[:32]

            # Bloom Filter check
            if await self._bloom.contains(cache_key):
                async with self._stats_lock:
                    self._stats["bloom_hits"] += 1
                return {"valid": False, "reason": "duplicate", "analysis_time_ms": 0.0}

            # v8.0: TTLCache check (faster than ShardedLRU for repeated texts)
            async with self._cache_lock:
                if cache_key in self._text_cache:
                    cached_result = dict(self._text_cache[cache_key])
                    async with self._stats_lock:
                        self._stats["cache_hits"] += 1
                    cached_result["analysis_time_ms"] = round((time.perf_counter() - start) * 1000, 2)
                    return cached_result

            await self._bloom.add(cache_key)

            async with self._stats_lock:
                self._stats["processed"] += 1

            is_arabic, arabic_ratio = self._is_arabic(cleaned)
            if CFG.LANGUAGE_FILTER and not is_arabic:
                return {"valid": False, "reason": "non_arabic", "analysis_time_ms": 0.0}

            sp = self._spam_score(cleaned)
            if sp > CFG.SPAM_SCORE_THRESHOLD:
                async with self._stats_lock:
                    self._stats["spam"] += 1
                return {"valid": False, "reason": "high_spam_score", "analysis_time_ms": 0.0}
            if any(pat in cleaned for pat in self.spam_patterns):
                return {"valid": False, "reason": "spam_pattern", "analysis_time_ms": 0.0}

            result = self._fast_path(cleaned)
            if result is not None:
                async with self._stats_lock:
                    self._stats["fast_path"] += 1
            else:
                result = self._fuzzy_path(text, cleaned)
                async with self._stats_lock:
                    self._stats["fuzzy_path"] += 1

            result.language = "ar" if is_arabic else "unknown"
            result.lang_conf = arabic_ratio
            result.spam_score = sp
            result.word_count = len(cleaned.split())
            result.analysis_time_ms = round((time.perf_counter() - start) * 1000, 2)

            async with self._stats_lock:
                if result.valid:
                    self._stats["valid"] += 1
                else:
                    self._stats["rejected"] += 1

            result_dict = result.to_dict()

            # v8.0: Store in both caches
            async with self._cache_lock:
                self._text_cache[cache_key] = result_dict
            await self._cache.set(cache_key, result_dict)

            return result_dict

        except Exception as e:
            logger.error(f"Filter.analyze error: {e}")
            return {
                "valid": False,
                "reason": "internal_error",
                "analysis_time_ms": round((time.perf_counter() - start) * 1000, 2),
            }

    async def get_telemetry(self) -> Dict[str, Any]:
        async with self._stats_lock:
            return dict(self._stats)

    async def clear_cache(self) -> None:
        await self._bloom.clear()
        self._text_cache.clear()
        logger.info("Filter caches cleared (bloom + TTL)")
