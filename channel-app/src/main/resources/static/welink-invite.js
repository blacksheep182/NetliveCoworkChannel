'use strict';

const loginButton = document.querySelector('#login');
const statusMessage = document.querySelector('#status');

if (document.body.hasAttribute('data-welink-callback')) {
  history.replaceState(null, '', '/welink/invite');
  const copyButton = document.querySelector('#copy-command');
  if (copyButton) {
    copyButton.addEventListener('click', async () => {
      const command = document.querySelector('#join-command').textContent;
      try {
        await navigator.clipboard.writeText(command);
        statusMessage.textContent = '已复制确认命令。';
      } catch {
        statusMessage.textContent = '请选择确认命令并手动复制。';
      }
    });
  }
}

if (loginButton) {
  const invitation = new URLSearchParams(location.hash.slice(1)).get('invite');
  if (location.hash) history.replaceState(null, '', location.pathname);
  if (invitation && /^[a-z0-9]{32}$/.test(invitation)) {
    loginButton.disabled = false;
    loginButton.addEventListener('click', async () => {
      loginButton.disabled = true;
      statusMessage.textContent = '正在打开 W3 登录…';
      try {
        const response = await fetch('/api/v1/welink/group-invitations/browser/start', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ invitation }),
        });
        const result = await response.json();
        if (!response.ok) throw new Error(result.message || '无法打开 W3 登录，请重试。');
        location.assign(result.authorizationUrl);
      } catch (error) {
        statusMessage.textContent = error.message || '无法打开 W3 登录，请重试。';
        loginButton.disabled = false;
      }
    });
  } else {
    statusMessage.textContent = '请打开群持有人发来的邀请链接。';
  }
}
