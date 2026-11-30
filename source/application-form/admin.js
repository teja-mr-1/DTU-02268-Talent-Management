const form = document.querySelector('#start');
const status = document.querySelector('#status');
form.addEventListener('submit', async event => {
  event.preventDefault();
  const button = form.querySelector('button');
  button.disabled = true;
  status.dataset.error = 'false';
  status.textContent = 'Starting…';
  try {
    const response = await fetch('/api/hiring', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({applicationPeriod: form.elements.namedItem('period').value.trim()})
    });
    const result = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(result.error || result.detail || 'Request failed');
    status.textContent = `Hiring requested. Hiring ID: ${result.hiringId} (application period ${result.applicationPeriod}). Continue in Camunda Tasklist.`;
  } catch (error) {
    status.dataset.error = 'true';
    status.textContent = error.message;
  } finally { button.disabled = false; }
});
