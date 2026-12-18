"""Shared crypto keyword watchlist and ecosystem matcher for NiFi and Spark.

Short tickers (e.g. ``btc``, ``eth``, ``sol``) require label/hyphen boundaries
so ordinary words such as ``method`` or ``solution`` do not trigger false
positives. Longer brand, wallet, exchange, and scam terms match as substrings.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Mapping

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


# Longer, unambiguous terms safe to match as case-insensitive substrings.
SUBSTRING_KEYWORDS_BY_ECOSYSTEM: Mapping[str, tuple[str, ...]] = {
    "bitcoin": ("bitcoin", "satoshi", "electrum"),
    "ethereum": ("ethereum", "etherscan", "myetherwallet", "uniswap", "arbitrum", "optimism"),
    "solana": ("solana", "solscan", "phantom", "raydium"),
    "binance": ("binance", "bscscan", "pancakeswap", "trustwallet"),
    "altcoins": (
        "cardano",
        "polkadot",
        "dogecoin",
        "ripple",
        "tether",
        "usdt",
        "usdc",
        "monero",
        "litecoin",
        "avalanche",
        "chainlink",
        "shiba",
    ),
    "exchanges": (
        "coinbase",
        "kraken",
        "bybit",
        "kucoin",
        "bitfinex",
        "bitstamp",
        "okx",
        "gateio",
        "mexc",
        "crypto-com",
    ),
    "wallets": (
        "metamask",
        "ledger",
        "trezor",
        "exodus",
        "rabby",
        "walletconnect",
        "seedphrase",
    ),
    "general_crypto": (
        "crypto",
        "blockchain",
        "defi",
        "web3",
        "airdrop",
        "staking",
        "memecoin",
        "opensea",
        "dapp",
    ),
}

# Short tickers require dot/hyphen/start/end boundaries to avoid false positives.
BOUNDARY_KEYWORDS_BY_ECOSYSTEM: Mapping[str, tuple[str, ...]] = {
    "bitcoin": ("btc",),
    "ethereum": ("eth",),
    "solana": ("sol",),
    "binance": ("bnb",),
    "altcoins": ("xrp", "ada", "trx", "matic", "pepe", "ton"),
    "general_crypto": ("nft", "swap", "dex"),
}

BOUNDARY_PREFIX = r"(^|[.\-_])"
BOUNDARY_SUFFIX = r"([.\-_]|$)"


def _all_substring_keywords() -> tuple[str, ...]:
    seen: list[str] = []
    for terms in SUBSTRING_KEYWORDS_BY_ECOSYSTEM.values():
        for term in terms:
            if term not in seen:
                seen.append(term)
    return tuple(seen)


def _all_boundary_keywords() -> tuple[str, ...]:
    seen: list[str] = []
    for terms in BOUNDARY_KEYWORDS_BY_ECOSYSTEM.values():
        for term in terms:
            if term not in seen:
                seen.append(term)
    return tuple(seen)


def build_nifi_domain_filter_regex() -> str:
    """Return a case-insensitive regex suitable for NiFi RouteOnContent."""
    substrings = "|".join(re.escape(term) for term in _all_substring_keywords())
    bounded = "|".join(re.escape(term) for term in _all_boundary_keywords())
    return (
        f"(?i)(?:{substrings}|"
        f"{BOUNDARY_PREFIX}(?:{bounded}){BOUNDARY_SUFFIX})"
    )


def match_crypto_domain(domain: str | None) -> tuple[bool, list[str], list[str]]:
    """Pure-Python matcher mirroring Spark's SQL keyword & ecosystem tagging."""
    if not domain:
        return False, [], []
    clean = domain.strip().lower().rstrip(".")
    if not clean:
        return False, [], []

    matched_keywords: list[str] = []
    matched_ecosystems: list[str] = []

    for ecosystem, terms in SUBSTRING_KEYWORDS_BY_ECOSYSTEM.items():
        for term in terms:
            if term in clean:
                if term not in matched_keywords:
                    matched_keywords.append(term)
                if ecosystem not in matched_ecosystems:
                    matched_ecosystems.append(ecosystem)

    for ecosystem, terms in BOUNDARY_KEYWORDS_BY_ECOSYSTEM.items():
        for term in terms:
            pattern = f"{BOUNDARY_PREFIX}{re.escape(term)}{BOUNDARY_SUFFIX}"
            if re.search(pattern, clean):
                if term not in matched_keywords:
                    matched_keywords.append(term)
                if ecosystem not in matched_ecosystems:
                    matched_ecosystems.append(ecosystem)

    return bool(matched_keywords), matched_keywords, matched_ecosystems


def _build_ecosystem_regex(ecosystem: str) -> str:
    parts: list[str] = []
    sub_terms = SUBSTRING_KEYWORDS_BY_ECOSYSTEM.get(ecosystem, ())
    if sub_terms:
        parts.append("|".join(re.escape(term) for term in sub_terms))
    bnd_terms = BOUNDARY_KEYWORDS_BY_ECOSYSTEM.get(ecosystem, ())
    if bnd_terms:
        bnd = "|".join(re.escape(term) for term in bnd_terms)
        parts.append(f"{BOUNDARY_PREFIX}(?:{bnd}){BOUNDARY_SUFFIX}")
    return f"(?:{'|'.join(parts)})"


def annotate_crypto_domains(
    df: "DataFrame", domain_col: str = "domain"
) -> "DataFrame":
    """Add ``is_crypto_related``, ``matched_keywords``, and ``matched_ecosystems``.

    Uses two combined regex extractions for keywords and one regex per ecosystem
    (8 total) so Spark's Catalyst optimizer compiles the plan in milliseconds.
    """
    from pyspark.sql import functions as F

    lower_domain = F.coalesce(F.lower(F.col(domain_col)), F.lit(""))

    sub_pattern = "(" + "|".join(re.escape(t) for t in _all_substring_keywords()) + ")"
    bnd_inner = "|".join(re.escape(t) for t in _all_boundary_keywords())
    bnd_pattern = f"(?<=^|[.\\-_])({bnd_inner})(?=[.\\-_]|$)"

    sub_matches = F.regexp_extract_all(lower_domain, F.lit(sub_pattern), F.lit(1))
    bnd_matches = F.regexp_extract_all(lower_domain, F.lit(bnd_pattern), F.lit(1))
    matched_keywords = F.array_distinct(F.concat(sub_matches, bnd_matches))

    ecosystem_names = list(SUBSTRING_KEYWORDS_BY_ECOSYSTEM.keys())
    for eco in BOUNDARY_KEYWORDS_BY_ECOSYSTEM:
        if eco not in ecosystem_names:
            ecosystem_names.append(eco)

    ecosystem_checks = [
        F.when(lower_domain.rlike(_build_ecosystem_regex(eco)), F.lit(eco))
        for eco in ecosystem_names
    ]
    matched_ecosystems = F.filter(
        F.array(*ecosystem_checks), lambda item: item.isNotNull()
    )

    return (
        df.withColumn("matched_keywords", matched_keywords)
        .withColumn("matched_ecosystems", matched_ecosystems)
        .withColumn("is_crypto_related", F.size(F.col("matched_keywords")) > 0)
    )
