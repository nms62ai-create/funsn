import asyncio
import logging

from auth.manager import AuthManager


class _FakeDb:
    def __init__(self, count: int = 0):
        self.count = count
        self.created = []
        self.users = {}

    async def get_user_count(self) -> int:
        return self.count

    async def get_user(self, username: str):
        return self.users.get(username)

    async def create_user(self, username: str, password_hash: str) -> int:
        self.created.append((username, password_hash))
        self.users[username] = {
            "id": len(self.created),
            "username": username,
            "password_hash": password_hash,
        }
        self.count += 1
        return len(self.created)


def test_ensure_default_user_defaults_to_admin_admin(monkeypatch, caplog):
    async def scenario():
        import auth.manager as auth_manager_module

        monkeypatch.setattr(auth_manager_module, "INITIAL_ADMIN_PASSWORD", "")
        monkeypatch.setattr(auth_manager_module, "ADMIN_USERNAME", "admin")

        fake_db = _FakeDb(count=0)
        manager = AuthManager(fake_db)
        with caplog.at_level(logging.INFO):
            await manager.ensure_default_user()

        assert len(fake_db.created) == 1
        username, password_hash = fake_db.created[0]
        assert username == "admin"
        assert manager.verify_password("admin", password_hash) is True
        assert "Bootstrap admin user created" in caplog.text
        assert "admin/admin" not in caplog.text

    asyncio.run(scenario())


def test_ensure_default_user_uses_bootstrap_password_override_without_logging_it(monkeypatch, caplog):
    async def scenario():
        import auth.manager as auth_manager_module

        monkeypatch.setattr(auth_manager_module, "INITIAL_ADMIN_PASSWORD", "bootstrap-secret")
        monkeypatch.setattr(auth_manager_module, "ADMIN_USERNAME", "admin")

        fake_db = _FakeDb(count=0)
        manager = AuthManager(fake_db)
        with caplog.at_level(logging.INFO):
            await manager.ensure_default_user()

        assert len(fake_db.created) == 1
        username, password_hash = fake_db.created[0]
        assert username == "admin"
        assert manager.verify_password("bootstrap-secret", password_hash) is True
        assert "bootstrap-secret" not in caplog.text
        assert "Bootstrap admin user created" in caplog.text

    asyncio.run(scenario())
