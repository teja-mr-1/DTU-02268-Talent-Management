# DCR simulation UI

Small standalone Angular app with two routes (`/login` and `/simulation`) and one shared state/API service (`src/app/dcr.service.ts`). Its styles are based on `../application-form/manager.css`, used by `distribution.html`.

## Run

With Node.js 22.12+ or 24 and npm:

```sh
cd source/dcr-ui
npm ci
npm start
```

Open http://localhost:4200. Sign in with a DCR Graphs username/password, enter a graph ID and select **Find simulations**. Choose a simulation from the dropdown to load it. Graph `2016808` is prefilled to match the existing Flink client. Click an available action to execute it; both panels then refresh. Use **Reload simulation** to see changes made by another client or retry a failed load.

```sh
npm run build
npm test
```

Production files are generated in `dist/dcr-ui/browser`. A production web server must serve `index.html` for Angular routes such as `/simulation`.

## Docker Compose

From the repository root:

```sh
docker compose up --build -d dcr-ui
```

Open http://localhost:4200 and sign in using the UI. Stop any local `npm start` server first because it uses the same port. The service also starts with the full `docker compose up --build -d` stack and has no dependencies on the other services.

The image builds Angular and serves the production bundle through nginx. nginx forwards `/api/` to DCR over verified HTTPS, preserves Authorization headers and error statuses, and removes `WWW-Authenticate` to avoid native browser login prompts. Angular routes fall back to `index.html`. DCR credentials are entered at runtime, not baked into the image or read from Compose environment variables.

## API proxy

The browser calls `/api/graphs` on the same origin as the app using HTTP Basic authentication and XML responses. With `npm start`, Angular's development server forwards `/api/**` to `https://repository.dcrgraphs.net`, preserving the path and Authorization header. This avoids browser CORS restrictions without a separate proxy service. The configuration is in `proxy.conf.cjs`; restart `npm start` after changing it.

The proxy removes the upstream `WWW-Authenticate` response header so invalid credentials produce the app's error message without opening a native browser login dialog. The HTTP error status and body are preserved. Apply the same header removal in a production reverse proxy.

Credentials are held only in service memory; signing out or reloading clears them. Login verifies access with `GET /api/graphs`.

The development proxy is not included in production builds. When deploying, configure your web server to forward `/api/` to `https://repository.dcrgraphs.net/api/`, preserving Authorization headers and request methods. Handle `/api/` before the Angular `index.html` fallback.

## Simulation picker

**Find simulations** makes one `GET /api/graphs/{graphId}/sims?isScenario=false` request. The dropdown shows titles, IDs, creation and initialization times when supplied by the API. Missing start times are marked unavailable. Simulations are sorted newest first locally.

The last graph's list is cached in memory. Reusing **Find simulations** for that graph makes no additional call; **Refresh list** explicitly reloads it. Changing graphs fetches a new list. There is no polling or per-simulation metadata lookup. Selecting a simulation makes two requests for current history and event availability; the cached list is not used as live execution state.

## Finishing a simulation

**Finish simulation** refreshes history and availability (two GET requests) and requires the latest `isAccepting` value to be true. Pending obligations block completion, including obligations on currently disabled actions. If accepting, it sends one `PUT /api/graphs/{graphId}/sims/{simulationId}?complete=true`. Completed simulations have execution and finish buttons disabled. The cached picker metadata is updated without another list request. Changes by other clients between the check and PUT remain subject to the DCR server's validation.

## API calls

- `GET /api/graphs`: validate credentials.
- `GET /api/graphs/{graphId}/sims?isScenario=false`: list simulations and available metadata.
- `GET /api/graphs/{graphId}/sims/{simulationId}?Format=DCRXMLLog`: retrieve the simulation trace. Event occurrences are shown in document order, including repeated events.
- `GET /api/graphs/{graphId}/sims/{simulationId}/events?filter=all`: retrieve current labels, enabled actions, pending obligations, and accepting status.
- `POST /api/graphs/{graphId}/sims/{simulationId}/events/{eventId}` with an empty body: execute an enabled action, matching the existing Java client.

Requests time out after 30 seconds. Actions are disabled during requests and after refresh failures to prevent using stale availability. If execution succeeds but refreshing fails, the UI says the action was executed and asks you to reload; it does not retry the POST automatically. Events needing additional data or a role use the API's defaults; this minimal UI does not collect those optional parameters.

References: [DCR REST API](https://documentation.dcr.design/documentation/dcr-active-repository/), [Postman examples](https://documentation.dcr.design/documentation/using-postman-to-access-dcr-active-repository/), [DCR XML log format](https://documentation.dcr.design/documentation/dcr-xml-log-the-foundation-for-process-mining/).
