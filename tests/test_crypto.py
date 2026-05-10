from storage.crypto import KeyVault


def test_keyvault_encrypt_decrypt_roundtrip(tmp_path):
    key_path = tmp_path / "master.key"
    vault = KeyVault(key_path)

    ciphertext = vault.encrypt("secret-value")

    assert key_path.exists()
    assert ciphertext != b"secret-value"
    assert vault.decrypt(ciphertext) == "secret-value"


def test_keyvault_reuses_existing_key(tmp_path):
    key_path = tmp_path / "master.key"
    vault_one = KeyVault(key_path)
    ciphertext = vault_one.encrypt("persisted-secret")

    key_before = key_path.read_bytes()
    vault_two = KeyVault(key_path)
    key_after = key_path.read_bytes()

    assert key_before == key_after
    assert vault_two.decrypt(ciphertext) == "persisted-secret"
