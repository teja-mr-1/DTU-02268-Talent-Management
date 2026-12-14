let applications = [];
const employees = ['Anna Nielsen', 'Lars Petersen', 'Maria Larsen'];
const status = document.querySelector('#status');

function renderRows(target, choosingReviewers) {
  for (const application of applications) {
    const row = document.createElement('tr');
    for (const value of [application.applicationId, application.name, application.position]) {
      const cell = document.createElement('td');
      cell.textContent = value;
      row.append(cell);
    }
    const cell = document.createElement('td');
    if (choosingReviewers) {
      const select = document.createElement('select');
      select.name = application.applicationId;
      select.required = true;
      select.setAttribute('aria-label', `Reviewer for ${application.name} (${application.applicationId})`);
      select.add(new Option('Choose an employee', ''));
      for (const employee of employees) select.add(new Option(employee, employee));
      cell.append(select);
    } else {
      cell.textContent = 'Pending';
    }
    row.append(cell);
    target.append(row);
  }
}

const queue = document.querySelector('#applications');
if (queue) {
  loadApplications('/applications?status=pending').then(() => {
    renderRows(queue, false);
    const summary = document.querySelector('#summary');
    for (const position of ['All pending', 'PhD student', 'Associate professor', 'Assistant professor', 'Full professor']) {
      const card = document.createElement('article');
      const label = document.createElement('span');
      label.textContent = position;
      const count = document.createElement('strong');
      count.textContent = position === 'All pending' ? applications.length :
        applications.filter(application => application.position === position).length;
      card.append(label, count);
      summary.append(card);
    }
    status.textContent = applications.length ? 'Application queue ready.' : 'No pending applications.';
  }).catch(showLoadError);
}

const assignments = document.querySelector('#assignments');
if (assignments) {
  document.querySelector('#confirm').disabled = true;
  loadApplications('/applications/pending').then(() => {
    renderRows(assignments, true);
    document.querySelector('#confirm').disabled = applications.length === 0;
    if (!applications.length) status.textContent = 'No pending applications.';
  }).catch(showLoadError);
  const form = document.querySelector('#distribution-form');
  const confirm = document.querySelector('#confirm');
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const selections = new FormData(form);
    const reviewers = form.querySelectorAll('select');
    reviewers.forEach(select => { select.disabled = true; });
    confirm.disabled = true;
    status.dataset.error = 'false';
    status.textContent = 'Confirming…';
    try {
      const response = await fetch('/applications/distribute', {
        method: 'PUT',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({assignments: applications.map(application => ({
          applicationId: application.applicationId, reviewer: selections.get(application.applicationId)
        }))})
      });
      if (!response.ok) throw new Error('Request failed');
      status.textContent = 'Distribution submitted for processing.';
      confirm.textContent = 'Submitted';
    } catch {
      status.dataset.error = 'true';
      status.textContent = 'Could not confirm distribution. Please try again.';
      reviewers.forEach(select => { select.disabled = false; });
      confirm.disabled = false;
    }
  });
}

async function loadApplications(url) {
  status.textContent = 'Loading applications…';
  const response = await fetch(url);
  if (!response.ok) throw new Error('Could not load pending applications.');
  applications = await response.json();
  status.textContent = '';
}

function showLoadError(error) {
  status.dataset.error = 'true';
  status.textContent = error.message;
}
