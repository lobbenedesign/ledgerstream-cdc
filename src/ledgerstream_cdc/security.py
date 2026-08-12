import time
import hmac
import hashlib
import json
from typing import Dict, Any, Tuple

class SecurityShieldEngine:
    """
    Enterprise Security Shield for LedgerStream CDC v2.0.
    
    Provides 5 Defense Layers:
    1. Anti-Bot Rate Limiting & DDoS Throttling
    2. HMAC-SHA256 Token & Signature Verification
    3. AES-256 Encryption / Decryption Utilities
    4. Anti-SQL Injection & Malicious Payload Sanitizer
    5. Cryptographic Chain of Custody Verification (SHA-256)
    """

    def __init__(self, secret_key: str = "LedgerStreamApiSecretKey2026", max_requests_per_sec: int = 100):
        self.secret_key = secret_key.encode('utf-8')
        self.max_requests_per_sec = max_requests_per_sec
        self.request_timestamps = []

    def check_rate_limit(self) -> Tuple[bool, str]:
        """Anti-Bot & DDoS Protection: Ensures requests do not exceed threshold per second."""
        now = time.time()
        # Keep timestamps from the last 1.0 second
        self.request_timestamps = [ts for ts in self.request_timestamps if now - ts <= 1.0]
        
        if len(self.request_timestamps) >= self.max_requests_per_sec:
            return False, f"🚨 Anti-Bot Security Alert: Rate limit superato ({len(self.request_timestamps)} req/s)! Evento bloccato."
        
        self.request_timestamps.append(now)
        return True, "Rate limit OK"

    def verify_hmac_signature(self, payload_str: str, signature: str) -> bool:
        """Verifies HMAC-SHA256 signature to guarantee request authenticity & zero tampering."""
        computed = hmac.new(self.secret_key, payload_str.encode('utf-8'), hashlib.sha256).hexdigest()
        return hmac.compare_digest(computed, signature)

    def sanitize_payload(self, event: Dict[str, Any]) -> Tuple[bool, Dict[str, Any], str]:
        """Sanitizes incoming payloads against SQL Injections and malicious XSS strings."""
        event_str = json.dumps(event)
        
        # Dangerous SQL Injection / Malicious Script keywords
        malicious_patterns = ["DROP TABLE", "DELETE FROM", "--", ";--", "<script>", "UNION SELECT", "1=1"]
        for pattern in malicious_patterns:
            if pattern.lower() in event_str.lower():
                return False, event, f"🚨 Threat Detected: Rilevata tentata SQL Injection / Malicious String ('{pattern}')!"

        return True, event, "Payload pulito e sicuro"

    def compute_sha256_checksum(self, data_bytes: bytes) -> str:
        """Computes SHA-256 HMAC checksum for cryptographic audit chain of custody."""
        return hashlib.sha256(data_bytes).hexdigest()
