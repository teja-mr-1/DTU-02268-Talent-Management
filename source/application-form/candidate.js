const form = document.querySelector('#lookup');
const rows = document.querySelector('#messages');
const status = document.querySelector('#status');
const answered = new Set();

function show(message, error = false) {
  status.dataset.error = String(error);
  status.textContent = message;
}

async function load() {
  const name = form.elements.namedItem('name').value.trim();
  if (!name) return;
  try {
    const response = await fetch(`/api/candidates/${encodeURIComponent(name)}/messages`);
    if (!response.ok) throw new Error(`Could not load messages (HTTP ${response.status})`);
    render(name, await response.json());
  } catch (error) { show(error.message, true); }
}

function render(name, letters) {
  rows.replaceChildren();
  if (letters.length === 0) {
    const row = rows.insertRow();
    const cell = row.insertCell();
    cell.colSpan = 3;
    cell.textContent = 'No messages yet.';
    return;
  }
  for (const letter of letters) {
    const row = rows.insertRow();
    row.insertCell().textContent = new Date(letter.sentAt).toLocaleString();
    const text = row.insertCell();
    text.className = 'wrap';
    text.textContent = letter.subject;
    const actions = row.insertCell();
    if (letter.kind === 'offer' && !answered.has(letter.id)) {
      for (const [label, accepted] of [['Accept', true], ['Reject', false]]) {
        const button = document.createElement('button');
        button.className = accepted ? 'button' : 'button secondary';
        button.textContent = label;
        button.addEventListener('click', () => respond(name, letter, accepted));
        actions.append(button, ' ');
      }
    }
  }
}

async function respond(name, letter, accepted) {
  try {
    const response = await fetch('/api/offers/response', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({hiringId: letter.hiringId, candidate: name, accepted})
    });
    if (!response.ok) throw new Error('Response could not be sent');
    answered.add(letter.id);
    show(accepted ? 'Offer accepted.' : 'Offer rejected.');
    load();
  } catch (error) { show(error.message, true); }
}

form.addEventListener('submit', event => { event.preventDefault(); show(''); load(); });
setInterval(load, 5000);
