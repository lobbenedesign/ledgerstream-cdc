from src.ledgerstream_cdc.security import SecurityShieldEngine


class TestRateLimit:
    def test_allows_requests_under_the_limit(self):
        shield = SecurityShieldEngine(max_requests_per_sec=5)
        for _ in range(5):
            ok, _ = shield.check_rate_limit()
            assert ok

    def test_blocks_requests_over_the_limit(self):
        shield = SecurityShieldEngine(max_requests_per_sec=3)
        for _ in range(3):
            shield.check_rate_limit()
        ok, msg = shield.check_rate_limit()
        assert not ok
        assert "Rate limit" in msg


class TestSanitizePayload:
    def test_flags_sql_injection_attempt(self):
        shield = SecurityShieldEngine()
        malicious = {"data": {"entry_id": "LDG_99'; DROP TABLE ledger_entries;--"}}
        safe, _, msg = shield.sanitize_payload(malicious)
        assert not safe
        assert "Threat Detected" in msg

    def test_clean_payload_passes(self):
        shield = SecurityShieldEngine()
        clean = {"data": {"entry_id": "LDG_101", "amount": 42.0}}
        safe, payload, _ = shield.sanitize_payload(clean)
        assert safe
        assert payload == clean


class TestHmacAndChecksum:
    def test_hmac_round_trip(self):
        shield = SecurityShieldEngine(secret_key="test-secret")
        payload = '{"entry_id": "X"}'
        signature = __import__("hmac").new(b"test-secret", payload.encode(), __import__("hashlib").sha256).hexdigest()
        assert shield.verify_hmac_signature(payload, signature)

    def test_hmac_rejects_tampered_payload(self):
        shield = SecurityShieldEngine(secret_key="test-secret")
        import hmac, hashlib
        signature = hmac.new(b"test-secret", b'{"entry_id": "X"}', hashlib.sha256).hexdigest()
        assert not shield.verify_hmac_signature('{"entry_id": "TAMPERED"}', signature)

    def test_checksum_is_deterministic(self):
        shield = SecurityShieldEngine()
        data = b"same-bytes"
        assert shield.compute_sha256_checksum(data) == shield.compute_sha256_checksum(data)
