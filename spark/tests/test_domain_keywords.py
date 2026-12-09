import re
import unittest

from spark.domain_keywords import (
    build_nifi_domain_filter_regex,
    match_crypto_domain,
)


class DomainKeywordsTest(unittest.TestCase):
    def test_matches_brands_wallets_exchanges_and_ecosystems(self):
        cases = [
            ("binance-airdrop-claim.xyz", True, {"binance", "airdrop"}, {"binance", "general_crypto"}),
            ("secure-metamask-wallet.io", True, {"metamask"}, {"wallets"}),
            ("solana-staking-bonus.com", True, {"solana", "staking"}, {"solana", "general_crypto"}),
            ("ww1.cryptotelle.com", True, {"crypto"}, {"general_crypto"}),
            ("ledger-live-recovery.net", True, {"ledger"}, {"wallets"}),
            ("btc-claim.example.org", True, {"btc"}, {"bitcoin"}),
            ("eth.verify-portal.io", True, {"eth"}, {"ethereum"}),
            ("claim-sol.xyz", True, {"sol"}, {"solana"}),
        ]

        for domain, expected_flag, expected_kw, expected_eco in cases:
            is_crypto, keywords, ecosystems = match_crypto_domain(domain)
            self.assertEqual(is_crypto, expected_flag, domain)
            self.assertTrue(expected_kw.issubset(set(keywords)), (domain, keywords))
            self.assertTrue(expected_eco.issubset(set(ecosystems)), (domain, ecosystems))

    def test_avoids_common_short_ticker_false_positives(self):
        benign_domains = [
            "method-analytics.com",
            "cloud-solution.org",
            "canada-travel.ca",
            "boston-marathon.org",
            "aesthetic-studio.io",
            "matrix-films.net",
            "",
            None,
        ]

        for domain in benign_domains:
            is_crypto, keywords, ecosystems = match_crypto_domain(domain)
            self.assertFalse(is_crypto, (domain, keywords))
            self.assertEqual(keywords, [])
            self.assertEqual(ecosystems, [])

    def test_nifi_regex_compiles_and_matches_same_positives_and_negatives(self):
        pattern = re.compile(build_nifi_domain_filter_regex())

        self.assertIsNotNone(pattern.search("Binance-Login.xyz"))
        self.assertIsNotNone(pattern.search("airdrop-eth.io"))
        self.assertIsNotNone(pattern.search("ww1.cryptotelle.com"))
        self.assertIsNone(pattern.search("method-analytics.com"))
        self.assertIsNone(pattern.search("cloud-solution.org"))
        self.assertIsNone(pattern.search("canada-travel.ca"))


if __name__ == "__main__":
    unittest.main()
