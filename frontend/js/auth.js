/**
 * Auth module — handles login form submission and token management.
 */

(function () {
    const form = document.getElementById('loginForm');
    if (!form) return; // Not on login page

    const errorEl = document.getElementById('loginError');
    const btnLogin = document.getElementById('loginBtn');

    form.addEventListener('submit', async (e) => {
        e.preventDefault();
        errorEl.style.display = 'none';
        btnLogin.disabled = true;
        btnLogin.textContent = 'Вход...';

        const username = document.getElementById('username').value.trim();
        const password = document.getElementById('password').value;

        try {
            const resp = await fetch('/api/login', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ username, password }),
            });

            const data = await resp.json();

            if (resp.ok && data.token) {
                localStorage.setItem('token', data.token);
                localStorage.setItem('username', data.username);
                window.location.href = '/';
            } else {
                errorEl.textContent = data.error || 'Ошибка авторизации';
                errorEl.style.display = 'block';
            }
        } catch (err) {
            errorEl.textContent = 'Ошибка сети: ' + err.message;
            errorEl.style.display = 'block';
        } finally {
            btnLogin.disabled = false;
            btnLogin.textContent = 'Войти';
        }
    });
})();
