"""Encryption utilities for secure API key storage using Fernet symmetric encryption."""

import os
from pathlib import Path
from cryptography.fernet import Fernet


class KeyVault:
    """Secure storage for API keys using Fernet symmetric encryption.

    On first run, generates a master key and saves it to disk.
    All API keys are encrypted/decrypted using this master key.
    """

    def __init__(self, master_key_path: Path):
        self._master_key_path = master_key_path
        self._fernet = self._load_or_create_key()

    def _load_or_create_key(self) -> Fernet:
        """Load existing master key or generate a new one."""
        if self._master_key_path.exists():
            with open(self._master_key_path, "rb") as f:
                key = f.read()
        else:
            key = Fernet.generate_key()
            self._master_key_path.parent.mkdir(parents=True, exist_ok=True)
            with open(self._master_key_path, "wb") as f:
                f.write(key)
            # Restrict permissions (owner only) — works on Linux/macOS
            try:
                os.chmod(self._master_key_path, 0o600)
            except OSError:
                pass  # Windows doesn't support chmod the same way
        return Fernet(key)

    def encrypt(self, plaintext: str) -> bytes:
        """Encrypt a plaintext string, returns encrypted bytes."""
        return self._fernet.encrypt(plaintext.encode("utf-8"))

    def decrypt(self, ciphertext: bytes) -> str:
        """Decrypt encrypted bytes back to plaintext string."""
        return self._fernet.decrypt(ciphertext).decode("utf-8")
