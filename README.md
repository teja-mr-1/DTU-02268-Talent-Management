# DTU Compute Talent Management System

**Course:** 02268 - Process-Oriented and Event-Driven Software Systems  
**Institution:** Technical University of Denmark (DTU)  

---

## 1. Overview
This repository contains the process models, event-processing components, and documentation for the DTU Compute Talent Management project.

---

## 2. Skeleton Structure

```text
DTU-02268-Talent-Management/
├── models/
│   ├── bpmn/           # Camunda BPMN models
│   ├── dcr/            # DCR graphs
│   └── dmn/            # DMN decision tables
├── cep-siddhi/         # Complex Event Processing (Siddhi)
├── presentation/       # Presentation slides
├── docs/               # Course project specifications
├── .gitignore
└── README.md
```

---

## 3. Modeling Tools & Links

* **Camunda Modeler (BPMN & DMN):** [https://camunda.com/download/modeler/](https://camunda.com/download/modeler/)
* **Process Doctor (DTU DCR Tool):** [https://processdoctor.compute.dtu.dk/](https://processdoctor.compute.dtu.dk/)
* **DCR Portal:** [https://www.dcrgraphs.net/](https://www.dcrgraphs.net/)
* **Siddhi CEP Engine:** [https://siddhi.io/](https://siddhi.io/)

## 4. Manager demo

With the applications service running, open `http://localhost:8090/manager.html`.
The overview and distribution pages load real intake applications after Flink's duplicate
check. Quarantined submissions are excluded. Counts include every supported position.

The overview calls `GET /applications?status=pending`; if a scale-up simulation is active,
this also executes DCR event `A1` and queues the first-view timing event. Without an active
simulation, applications are still visible. The distribution page reads
`GET /applications/pending` without executing another DCR event.
Confirmation calls `PUT /applications/distribute`, which requires an active simulation,
queues the assignments and returns HTTP 202. Flink analyzes employee workloads before
executing DCR event `A12`. Successfully distributed applications leave the pending list;
failed DCR calls leave them pending. The pending list is in memory and lost on restart.
The existing application form remains at `/index.html`.

## 5. DCR scale-up process

Set `DCR_USERNAME` and `DCR_PASSWORD` in your environment or a local Compose `.env`
file before running `docker compose up --build -d`. Spring reads these through
`dcr.username` and `dcr.password` in `application.properties`; every DCR request
uses Basic Auth. `dcr.base-url` points to graph `2016808`.

Crossing the rolling-hour threshold (more than five applications) creates a DCR
simulation, lists simulations, and stores the newest ID by its `created` timestamp.
An active process prevents another scale-up. State is shared in memory between
the embedded Flink job and HTTP endpoints and lasts until the application restarts;
there is currently no completion/reset flow. Distribution requests return HTTP 409 when
no simulation ID is available and HTTP 502 when DCR rejects or cannot receive an event.

The application-received process continues to use Camunda.

## 6. DCR conformance checking

The `conformance` service (`source/conformance-service`, port `8091`) runs DTU Process
Doctor's `dcr-engine` (`hugoalopez-dtu/dcr-js`, fetched at build time) over HTTP
(`POST /check`, `GET /health`).

In `source/flink-app`, inject `ConformanceChecker` and call `check(modelFile, logFile)`
or `checkXml(modelXml, modelName, logXml, logName)`. The service URL comes from
`CONFORMANCE_SERVICE_URL` (set in `compose.yaml`).
Each XES event's `concept:name` and `role` attributes must match the DCR model's
`description` and `role` attributes.

Run tests with `cd source/conformance-service && npm test` and `cd source/flink-app && ./gradlew test`.

## 7. Full professor hiring (Camunda + Flink messaging)

`models/bpmn/P03_ASIS_Hiring_FullProfessor_G8.bpmn` (processes `hiring-full-professor` and
`external-assessment`) is deployed with its forms by `deploy-processes`. All of its messages go
through the applications service:

- **Start:** an administrator opens `http://localhost:8090/admin.html` and sets the application
  period (ISO duration, e.g. `P30D`, or `PT2M` for a demo). `POST /api/hiring` → Flink → Camunda
  creates the instance with `hiring_id`, `position = "Full professor"` and `application_period`.
  Applications do not start this process.
- **Applications:** "Publish position posting" sets `application_deadline`. "Collect applications"
  loops (receive task → "Register applicant") until the deadline timer fires. A "Full professor"
  application from `/index.html` is published by Flink as message `application_received`
  (correlation key `"Full professor"`, TTL 1 min to cover the loop). Other positions still start
  `application-received`.
- **Send tasks:** all use job type `send-message`. The service polls these jobs, Flink delivers them and
  completes the job. Header `channel=candidate` puts a message in the candidate's mailbox
  (`/candidate.html`, `GET /api/candidates/{name}/messages`). `channel=process` publishes the Camunda message
  named in header `message` (`assessment_requested` starts `external-assessment`; `committee_feedback`
  is correlated on `hiring_id`).
- **Offer:** the candidate accepts or rejects on `/candidate.html` → `POST /api/offers/response` →
  message `offer_response` (correlated on `hiring_id`, variable `offer_accepted`).

- **Conformance trace:** read from Camunda's own history, not a process variable. BPMN elements that count
  as a DCR activity carry zeebe extension properties `dcr-activity` and `dcr-role`, set to the exact
  `description`/`role` of an event in `models/dcr/hiring_full_professor_compliance.xml`. Decision outcomes
  are marked by intermediate throw events on the outgoing branch, and multi-instance tasks by the throw
  event that follows them, so each is logged once. Both end paths run "Submit trace for conformance check"
  (job type `check-conformance`): Flink waits until Camunda's search API shows that task, reads the
  instance's completed elements (`POST /v2/element-instances/search`) and the mapping from the deployed BPMN
  (`GET /v2/process-definitions/{key}/xml`), and orders them by `endDate`. It then
  builds an XES log (trace `hiring-<hiring_id>`), checks it against the DCR model (`HIRING_DCR_MODEL`,
  copied into the image) and completes the job with variable `conformance_result`
  (`conformant`, `violating`, `details`, …).

Mailbox contents live in memory and are lost on restart. Set `CAMUNDA_JOB_WORKER_ENABLED=false` to
turn off the job worker.

## 8. DCR simulation UI

Run `docker compose up --build -d dcr-ui` and open http://localhost:4200.
The Angular UI lets you sign in, select simulations, execute enabled actions, and
finish accepting simulations. Its nginx server proxies DCR API calls and serves
Angular routes. It also starts as part of the full Compose stack. Stop a local
Angular development server first if it already occupies port 4200.
See [DCR UI instructions](source/dcr-ui/README.md).
