"""Phishing & typosquatting domain classification and multi-scenario evaluation.

Compares three supervised classifiers over lexical and brand-impersonation features:
  1. ``logistic_regression``     — linear interpretable baseline.
  2. ``random_forest``           — bagging tree ensemble.
  3. ``hist_gradient_boosting``  — gradient boosted trees.
"""

from __future__ import annotations

from collections import Counter
import math
import time
from typing import Any, Iterable, Sequence

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    confusion_matrix,
    precision_recall_fscore_support,
    roc_auc_score,
)
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler


PHISHING_MODEL_NAME = "phishing_domain"

OFFICIAL_CRYPTO_DOMAINS: frozenset[str] = frozenset(
    {
        "binance.com",
        "binance.us",
        "coinbase.com",
        "kraken.com",
        "metamask.io",
        "ledger.com",
        "trezor.io",
        "solana.com",
        "ethereum.org",
        "bitcoin.org",
        "phantom.app",
        "uniswap.org",
        "pancakeswap.finance",
        "trustwallet.com",
        "bybit.com",
        "okx.com",
        "kucoin.com",
        "opensea.io",
        "etherscan.io",
        "solscan.io",
        "bscscan.com",
    }
)

TARGET_BRANDS: tuple[str, ...] = (
    "binance",
    "coinbase",
    "metamask",
    "ledger",
    "solana",
    "ethereum",
    "bitcoin",
    "phantom",
    "uniswap",
    "kraken",
    "trezor",
    "pancakeswap",
    "trustwallet",
    "bybit",
    "kucoin",
    "opensea",
)

SUSPICIOUS_TLDS: frozenset[str] = frozenset(
    {
        "xyz",
        "top",
        "click",
        "icu",
        "vip",
        "site",
        "online",
        "shop",
        "buzz",
        "club",
        "tk",
        "ml",
        "ga",
        "cf",
        "gq",
        "live",
        "cc",
        "pw",
        "support",
        "pro",
    }
)

SCAM_LURE_TOKENS: tuple[str, ...] = (
    "airdrop",
    "claim",
    "verify",
    "login",
    "signin",
    "recovery",
    "recover",
    "seed",
    "phrase",
    "support",
    "helpdesk",
    "bonus",
    "reward",
    "wallet",
    "connect",
    "sync",
    "presale",
    "secure",
    "validate",
    "rectify",
    "restore",
    "unstake",
    "mint",
    "free",
)

PHISHING_FEATURE_DEFINITIONS: dict[str, dict[str, str]] = {
    "domain_length": {
        "formula": "len(domain)",
        "unit": "characters",
        "type": "int",
        "role": "independent",
        "description": "Total character length of the normalized domain name.",
    },
    "subdomain_depth": {
        "formula": "max(num_labels - 2, 0)",
        "unit": "labels",
        "type": "int",
        "role": "independent",
        "description": "Number of subdomain levels left of the registrable domain.",
    },
    "digit_count": {
        "formula": "count(c in '0'..'9')",
        "unit": "characters",
        "type": "int",
        "role": "independent",
        "description": "Count of numeric digits in the domain name.",
    },
    "digit_ratio": {
        "formula": "digit_count / max(domain_length, 1)",
        "unit": "ratio [0, 1]",
        "type": "float",
        "role": "independent",
        "description": "Proportion of digits relative to total domain length.",
    },
    "hyphen_count": {
        "formula": "count(c == '-')",
        "unit": "characters",
        "type": "int",
        "role": "independent",
        "description": "Number of hyphens (common in combosquatted phishing domains).",
    },
    "hyphen_ratio": {
        "formula": "hyphen_count / max(domain_length, 1)",
        "unit": "ratio [0, 1]",
        "type": "float",
        "role": "independent",
        "description": "Proportion of hyphens relative to total domain length.",
    },
    "shannon_entropy": {
        "formula": "-sum(p_i * log2(p_i)) over characters excluding dots",
        "unit": "bits/char",
        "type": "float",
        "role": "independent",
        "description": "Character-level Shannon entropy capturing randomized/DGA labels.",
    },
    "max_brand_similarity": {
        "formula": "max normalized Levenshtein similarity across non-official domain tokens vs. TARGET_BRANDS",
        "unit": "similarity [0, 1]",
        "type": "float",
        "role": "independent",
        "description": "Closest typosquatting/impersonation match to official crypto brands (0 for official root domains).",
    },
    "is_suspicious_tld": {
        "formula": "1 if tld in SUSPICIOUS_TLDS else 0",
        "unit": "binary {0, 1}",
        "type": "int",
        "role": "independent",
        "description": "Whether the top-level domain belongs to high-abuse/low-cost phishing TLDs.",
    },
    "scam_lure_keyword_count": {
        "formula": "count(token in domain for token in SCAM_LURE_TOKENS)",
        "unit": "tokens",
        "type": "int",
        "role": "independent",
        "description": "Count of social-engineering lure terms (e.g., airdrop, claim, verify, seed, wallet).",
    },
    "is_wildcard": {
        "formula": "1 if domain.startswith('*.') else 0",
        "unit": "binary {0, 1}",
        "type": "int",
        "role": "independent",
        "description": "Indicates whether the TLS certificate covers a wildcard domain.",
    },
}

PHISHING_FEATURE_COLUMNS: tuple[str, ...] = tuple(PHISHING_FEATURE_DEFINITIONS.keys())


def _levenshtein_distance(a: str, b: str) -> int:
    if a == b:
        return 0
    if not a:
        return len(b)
    if not b:
        return len(a)
    prev = list(range(len(b) + 1))
    for i, ca in enumerate(a, start=1):
        curr = [i]
        for j, cb in enumerate(b, start=1):
            cost = 0 if ca == cb else 1
            curr.append(min(curr[j - 1] + 1, prev[j] + 1, prev[j - 1] + cost))
        prev = curr
    return prev[-1]


def _normalized_similarity(a: str, b: str) -> float:
    max_len = max(len(a), len(b))
    if max_len == 0:
        return 0.0
    return 1.0 - (_levenshtein_distance(a, b) / max_len)


def _shannon_entropy(text: str) -> float:
    clean = text.replace(".", "").replace("*", "")
    if not clean:
        return 0.0
    counts = Counter(clean)
    n = len(clean)
    return -sum((c / n) * math.log2(c / n) for c in counts.values())


def _is_official_domain(domain: str) -> bool:
    clean = domain.lstrip("*.")
    for official in OFFICIAL_CRYPTO_DOMAINS:
        if clean == official or clean.endswith("." + official):
            return True
    return False


def extract_single_domain_features(raw_domain: str) -> dict[str, float | int]:
    """Compute all 11 phishing-classification features for one domain name."""
    domain = (raw_domain or "").strip().lower().rstrip(".")
    is_wildcard = 1 if domain.startswith("*.") else 0
    clean = domain[2:] if is_wildcard else domain
    labels = [lbl for lbl in clean.split(".") if lbl]
    tld = labels[-1] if len(labels) >= 2 else ""

    length = len(domain)
    subdomain_depth = max(len(labels) - 2, 0)
    digit_count = sum(ch.isdigit() for ch in domain)
    hyphen_count = domain.count("-")

    # Split labels on hyphens to compare individual tokens against crypto brands.
    host_labels = labels[:-1] if len(labels) >= 2 else labels
    tokens = [tok for lbl in host_labels for tok in lbl.split("-") if len(tok) >= 3]

    if _is_official_domain(clean):
        max_sim = 0.0
    else:
        max_sim = 0.0
        for tok in tokens:
            for brand in TARGET_BRANDS:
                sim = _normalized_similarity(tok, brand)
                if sim > max_sim:
                    max_sim = sim

    host_joined = ".".join(host_labels)
    lure_count = sum(1 for kw in SCAM_LURE_TOKENS if kw in host_joined)

    return {
        "domain_length": length,
        "subdomain_depth": subdomain_depth,
        "digit_count": digit_count,
        "digit_ratio": round(digit_count / max(length, 1), 6),
        "hyphen_count": hyphen_count,
        "hyphen_ratio": round(hyphen_count / max(length, 1), 6),
        "shannon_entropy": round(_shannon_entropy(clean), 6),
        "max_brand_similarity": round(max_sim, 6),
        "is_suspicious_tld": 1 if tld in SUSPICIOUS_TLDS else 0,
        "scam_lure_keyword_count": lure_count,
        "is_wildcard": is_wildcard,
    }


def extract_domain_features(domains: Iterable[str]) -> pd.DataFrame:
    """Extract feature DataFrame for a sequence of domains."""
    rows = [extract_single_domain_features(d) for d in domains]
    return pd.DataFrame(rows, columns=list(PHISHING_FEATURE_COLUMNS))


def _typo_variant(brand: str, rng: np.random.Generator) -> str:
    if len(brand) < 4:
        return brand
    mode = int(rng.integers(0, 4))
    idx = int(rng.integers(1, len(brand) - 1))
    if mode == 0:  # deletion
        return brand[:idx] + brand[idx + 1 :]
    if mode == 1:  # adjacent swap
        return brand[:idx] + brand[idx + 1] + brand[idx] + brand[idx + 2 :]
    if mode == 2:  # character doubling
        return brand[:idx] + brand[idx] + brand[idx:]
    # homoglyph / digit lookalike
    subs = {"o": "0", "i": "1", "l": "1", "e": "3", "a": "4", "s": "5"}
    chars = list(brand)
    for pos, ch in enumerate(chars):
        if ch in subs:
            chars[pos] = subs[ch]
            return "".join(chars)
    chars[idx] = "x"
    return "".join(chars)


def generate_phishing_benchmark(
    n_benign: int = 1200,
    n_phishing: int = 1200,
    seed: int = 42,
) -> pd.DataFrame:
    """Build a reproducible labeled benchmark with brand & TLD metadata for scenarios."""
    rng = np.random.default_rng(seed)

    standard_tlds = ["com", "org", "net", "io", "co", "app", "dev", "eu", "pl", "de"]
    suspicious_tlds = sorted(SUSPICIOUS_TLDS)

    benign_roots = [
        "cloud", "data", "studio", "analytics", "design", "news", "media", "shop",
        "finance", "global", "market", "tech", "labs", "ventures", "capital",
        "academy", "research", "portal", "health", "travel", "music", "books",
        "coffee", "bakery", "garden", "motors", "energy", "logistics", "software",
        "systems", "network", "security", "crypto-news", "cryptoblog", "web3daily",
        "chaindata", "blockexplorer", "defitracker", "cryptoresearch", "coinjournal",
    ]
    benign_subs = ["", "", "", "www.", "api.", "docs.", "blog.", "app.", "mail.", "cdn."]

    records: list[dict[str, Any]] = []

    # Include official crypto domains & legitimate subdomains as benign ground truth.
    for official in sorted(OFFICIAL_CRYPTO_DOMAINS):
        for sub in ("", "www.", "api.", "docs.", "status."):
            records.append(
                {
                    "domain": f"{sub}{official}",
                    "label": 0,
                    "target_brand": official.split(".")[0],
                    "tld_group": "standard",
                    "pattern": "official",
                }
            )

    while sum(1 for r in records if r["label"] == 0) < n_benign:
        sub = str(rng.choice(benign_subs))
        w1 = str(rng.choice(benign_roots))
        use_two = bool(rng.random() < 0.45)
        w2 = str(rng.choice(benign_roots)) if use_two else ""
        sep = "-" if (use_two and rng.random() < 0.3) else ""
        num = str(int(rng.integers(1, 99))) if rng.random() < 0.12 else ""
        tld = (
            str(rng.choice(suspicious_tlds))
            if rng.random() < 0.08
            else str(rng.choice(standard_tlds))
        )
        domain = f"{sub}{w1}{sep}{w2}{num}.{tld}"
        records.append(
            {
                "domain": domain,
                "label": 0,
                "target_brand": "none",
                "tld_group": "suspicious" if tld in SUSPICIOUS_TLDS else "standard",
                "pattern": "benign_general",
            }
        )

    lures = list(SCAM_LURE_TOKENS)
    for i in range(n_phishing):
        brand = str(TARGET_BRANDS[i % len(TARGET_BRANDS)])
        pattern_pick = i % 4
        # Ensure ~35% of phishing domains use standard TLDs so Scenario 3 has rich coverage
        use_standard_tld = (pattern_pick == 3) or (rng.random() < 0.25)
        tld = (
            str(rng.choice(["com", "org", "net"]))
            if use_standard_tld
            else str(rng.choice(suspicious_tlds))
        )
        lure1 = str(rng.choice(lures))
        lure2 = str(rng.choice(lures))
        digits = str(int(rng.integers(10, 9999))) if rng.random() < 0.45 else ""
        wild = "*." if rng.random() < 0.15 else ""

        if pattern_pick == 0:  # combosquatting
            domain = f"{wild}{brand}-{lure1}{('-' + digits) if digits else ''}.{tld}"
            pat = "combosquat"
        elif pattern_pick == 1:  # typosquatting
            typo = _typo_variant(brand, rng)
            domain = f"{wild}{typo}-{lure1}.{tld}" if rng.random() < 0.7 else f"{wild}{typo}{digits}.{tld}"
            pat = "typosquat"
        elif pattern_pick == 2:  # deep subdomain impersonation
            rand_tag = f"{lure2}{digits or '24'}"
            domain = f"{brand}.{lure1}.{rand_tag}-portal.{tld}"
            pat = "subdomain_spoof"
        else:  # standard-TLD stealth phishing
            typo = _typo_variant(brand, rng) if rng.random() < 0.5 else brand
            domain = f"{typo}-{lure1}-{lure2}.{tld}" if rng.random() < 0.6 else f"secure-{typo}-{lure1}.{tld}"
            pat = "standard_tld_phish"

        records.append(
            {
                "domain": domain,
                "label": 1,
                "target_brand": brand,
                "tld_group": "standard" if tld not in SUSPICIOUS_TLDS else "suspicious",
                "pattern": pat,
            }
        )

    bench = pd.DataFrame(records).drop_duplicates(subset=["domain"]).reset_index(drop=True)
    feats = extract_domain_features(bench["domain"])
    return pd.concat([bench, feats], axis=1)


def _build_classifiers(seed: int = 42) -> dict[str, Any]:
    return {
        "logistic_regression": Pipeline(
            [
                ("scaler", StandardScaler()),
                ("clf", LogisticRegression(max_iter=500, random_state=seed)),
            ]
        ),
        "random_forest": RandomForestClassifier(
            n_estimators=150,
            max_depth=12,
            random_state=seed,
            n_jobs=2,
        ),
        "hist_gradient_boosting": HistGradientBoostingClassifier(
            max_iter=150,
            max_depth=8,
            learning_rate=0.08,
            random_state=seed,
        ),
    }


def calibrate_decision_threshold(
    y_true: np.ndarray,
    probs: np.ndarray,
    max_fpr: float = 0.02,
) -> float:
    """Pick probability threshold maximizing F1 while enforcing FPR <= ``max_fpr``."""
    y_arr = np.asarray(y_true, dtype=int)
    p_arr = np.asarray(probs, dtype=float)
    candidates = np.linspace(0.05, 0.95, 91)

    best_feasible: tuple[float, float, float, float] | None = None
    best_fallback: tuple[float, float, float] | None = None

    for thr in candidates:
        preds = (p_arr >= thr).astype(int)
        tn, fp, fn, tp = confusion_matrix(y_arr, preds, labels=[0, 1]).ravel()
        fpr = float(fp / max(fp + tn, 1))
        precision = float(tp / max(tp + fp, 1))
        recall = float(tp / max(tp + fn, 1))
        f1 = (
            2.0 * precision * recall / (precision + recall)
            if (precision + recall) > 0.0
            else 0.0
        )

        # Rank feasible thresholds by highest F1, then lowest FPR, then proximity to 0.5
        if fpr <= max_fpr:
            key = (f1, -fpr, -abs(float(thr) - 0.5), float(thr))
            if best_feasible is None or key > best_feasible:
                best_feasible = key

        # Fallback if no threshold satisfies max_fpr: minimize FPR, then maximize F1
        fb_key = (-fpr, f1, float(thr))
        if best_fallback is None or fb_key > best_fallback:
            best_fallback = fb_key

    if best_feasible is not None:
        return round(best_feasible[3], 4)
    assert best_fallback is not None
    return round(best_fallback[2], 4)


def _eval_classifier(
    model: Any,
    X_test: np.ndarray,
    y_test: np.ndarray,
    threshold: float = 0.5,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    probs = model.predict_proba(X_test)[:, 1]
    preds = (probs >= threshold).astype(int)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0

    precision, recall, f1, _ = precision_recall_fscore_support(
        y_test, preds, average="binary", zero_division=0
    )
    tn, fp, fn, tp = confusion_matrix(y_test, preds, labels=[0, 1]).ravel()
    result: dict[str, Any] = {
        "decision_threshold": round(float(threshold), 4),
        "precision": round(float(precision), 4),
        "recall": round(float(recall), 4),
        "f1": round(float(f1), 4),
        "fpr": round(float(fp / max(fp + tn, 1)), 4),
        "tp": int(tp),
        "fp": int(fp),
        "tn": int(tn),
        "fn": int(fn),
        "latency_ms_per_1k": round(elapsed_ms * 1000.0 / max(len(X_test), 1), 3),
    }
    if len(np.unique(y_test)) == 2:
        result["roc_auc"] = round(float(roc_auc_score(y_test, probs)), 4)
        result["pr_auc"] = round(float(average_precision_score(y_test, probs)), 4)
    return result


def evaluate_phishing_models(
    live_domains_df: pd.DataFrame | None = None,
    seed: int = 42,
    max_fpr: float = 0.02,
) -> dict[str, Any]:
    """Train & evaluate P1/P2/P3 across 4 scenarios + optional live HDFS scoring.

    Each classifier's decision threshold is calibrated on a stratified 20%
    validation split carved from training data to maximize F1 subject to
    ``FPR <= max_fpr``, then persisted in Model Registry metadata.
    """
    bench = generate_phishing_benchmark(n_benign=1200, n_phishing=1200, seed=seed)
    feat_cols = list(PHISHING_FEATURE_COLUMNS)

    # Scenario 1a: Balanced 50/50 split
    train_df, test_bal = train_test_split(
        bench, test_size=0.25, stratify=bench["label"], random_state=seed
    )
    fit_df, val_df = train_test_split(
        train_df, test_size=0.20, stratify=train_df["label"], random_state=seed
    )
    X_fit = fit_df[feat_cols].to_numpy(dtype=float)
    y_fit = fit_df["label"].to_numpy(dtype=int)
    X_val = val_df[feat_cols].to_numpy(dtype=float)
    y_val = val_df["label"].to_numpy(dtype=int)
    X_train = train_df[feat_cols].to_numpy(dtype=float)
    y_train = train_df["label"].to_numpy(dtype=int)

    # Scenario 1b: Realistic Imbalanced test set (5% phishing / 95% benign)
    ben_test = test_bal[test_bal["label"] == 0]
    phi_test = test_bal[test_bal["label"] == 1]
    n_phi_imbal = max(1, int(round(len(ben_test) * (0.05 / 0.95))))
    phi_sample = phi_test.sample(
        n=min(n_phi_imbal, len(phi_test)), random_state=seed
    )
    test_imbal = pd.concat([ben_test, phi_sample], ignore_index=True)

    # Scenario 3: Standard-TLD adversarial shift (phishing ONLY on .com/.org/.net)
    phi_std = test_bal[(test_bal["label"] == 1) & (test_bal["tld_group"] == "standard")]
    test_std_tld = pd.concat([ben_test, phi_std], ignore_index=True)

    # Calibrate decision thresholds on validation split, then refit on full train_df
    cal_models = _build_classifiers(seed=seed)
    thresholds_by_model: dict[str, float] = {}
    for name, clf in cal_models.items():
        clf.fit(X_fit, y_fit)
        val_probs = clf.predict_proba(X_val)[:, 1]
        thresholds_by_model[name] = calibrate_decision_threshold(
            y_val, val_probs, max_fpr=max_fpr
        )

    main_models = _build_classifiers(seed=seed)
    train_times_ms: dict[str, float] = {}
    for name, clf in main_models.items():
        t0 = time.perf_counter()
        clf.fit(X_train, y_train)
        train_times_ms[name] = round((time.perf_counter() - t0) * 1000.0, 2)

    scenarios: dict[str, dict[str, dict[str, Any]]] = {
        "balanced_50_50": {},
        "imbalanced_5pct_phishing": {},
        "brand_holdout_unseen": {},
        "standard_tld_adversarial": {},
    }

    for name, clf in main_models.items():
        thr = thresholds_by_model[name]
        scenarios["balanced_50_50"][name] = _eval_classifier(
            clf,
            test_bal[feat_cols].to_numpy(float),
            test_bal["label"].to_numpy(int),
            threshold=thr,
        )
        scenarios["imbalanced_5pct_phishing"][name] = _eval_classifier(
            clf,
            test_imbal[feat_cols].to_numpy(float),
            test_imbal["label"].to_numpy(int),
            threshold=thr,
        )
        scenarios["standard_tld_adversarial"][name] = _eval_classifier(
            clf,
            test_std_tld[feat_cols].to_numpy(float),
            test_std_tld["label"].to_numpy(int),
            threshold=thr,
        )

    # Scenario 2: Brand-Holdout Generalization (train on first half of brands, test on unseen brands)
    seen_brands = set(TARGET_BRANDS[: len(TARGET_BRANDS) // 2])
    unseen_brands = set(TARGET_BRANDS[len(TARGET_BRANDS) // 2 :])
    benign_all = bench[bench["label"] == 0]
    ben_tr, ben_te = train_test_split(benign_all, test_size=0.3, random_state=seed)
    phi_tr = bench[(bench["label"] == 1) & (bench["target_brand"].isin(seen_brands))]
    phi_te = bench[(bench["label"] == 1) & (bench["target_brand"].isin(unseen_brands))]
    holdout_train = pd.concat([ben_tr, phi_tr], ignore_index=True)
    holdout_test = pd.concat([ben_te, phi_te], ignore_index=True)
    ho_fit, ho_val = train_test_split(
        holdout_train,
        test_size=0.20,
        stratify=holdout_train["label"],
        random_state=seed,
    )

    holdout_cal_models = _build_classifiers(seed=seed)
    holdout_thresholds: dict[str, float] = {}
    for name, clf in holdout_cal_models.items():
        clf.fit(ho_fit[feat_cols].to_numpy(float), ho_fit["label"].to_numpy(int))
        ho_val_probs = clf.predict_proba(ho_val[feat_cols].to_numpy(float))[:, 1]
        holdout_thresholds[name] = calibrate_decision_threshold(
            ho_val["label"].to_numpy(int), ho_val_probs, max_fpr=max_fpr
        )

    holdout_models = _build_classifiers(seed=seed)
    for name, clf in holdout_models.items():
        clf.fit(
            holdout_train[feat_cols].to_numpy(float),
            holdout_train["label"].to_numpy(int),
        )
        scenarios["brand_holdout_unseen"][name] = _eval_classifier(
            clf,
            holdout_test[feat_cols].to_numpy(float),
            holdout_test["label"].to_numpy(int),
            threshold=holdout_thresholds[name],
        )

    mean_f1 = {
        name: round(
            float(np.mean([scenarios[s][name]["f1"] for s in scenarios])),
            4,
        )
        for name in main_models
    }
    best_model_name = max(mean_f1, key=mean_f1.get)
    best_model = main_models[best_model_name]
    best_threshold = thresholds_by_model[best_model_name]

    live_scoring: dict[str, Any] = {"scored_rows": 0, "flagged_count": 0, "top_suspicious": []}
    if live_domains_df is not None and len(live_domains_df) > 0:
        domains_series = live_domains_df["domain"].dropna().astype(str).drop_duplicates()
        if len(domains_series) > 0:
            live_feats = extract_domain_features(domains_series)
            probs = best_model.predict_proba(live_feats[feat_cols].to_numpy(float))[:, 1]
            scored = pd.DataFrame(
                {
                    "domain": domains_series.to_numpy(),
                    "phishing_probability": np.round(probs, 4),
                    "max_brand_similarity": live_feats["max_brand_similarity"].to_numpy(),
                    "scam_lure_keyword_count": live_feats["scam_lure_keyword_count"].to_numpy(),
                    "is_suspicious_tld": live_feats["is_suspicious_tld"].to_numpy(),
                }
            )
            flagged = scored[scored["phishing_probability"] >= best_threshold]
            live_scoring = {
                "scored_rows": int(len(scored)),
                "flagged_count": int(len(flagged)),
                "flagged_rate": round(float(len(flagged) / max(len(scored), 1)), 4),
                "decision_threshold": best_threshold,
                "top_suspicious": scored.nlargest(10, "phishing_probability").to_dict(
                    orient="records"
                ),
            }

    return {
        "best_model_name": best_model_name,
        "best_model": best_model,
        "decision_threshold": best_threshold,
        "thresholds_by_model": thresholds_by_model,
        "calibration_max_fpr": float(max_fpr),
        "mean_f1_by_model": mean_f1,
        "train_times_ms": train_times_ms,
        "scenarios": scenarios,
        "live_hdfs_scoring": live_scoring,
        "feature_columns": feat_cols,
        "feature_definitions": PHISHING_FEATURE_DEFINITIONS,
        "benchmark_rows": int(len(bench)),
    }
