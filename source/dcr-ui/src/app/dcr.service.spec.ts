// @vitest-environment jsdom
import '@angular/compiler';
import { createEnvironmentInjector, EnvironmentInjector, runInInjectionContext } from '@angular/core';
import { HttpClient, HttpErrorResponse } from '@angular/common/http';
import { of, throwError } from 'rxjs';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { DcrService } from './dcr.service';

const log = '<log><trace id="sim"><event id="A" timestamp="2026-12-13T10:00:00Z"/><event id="B"/><event id="A"/></trace></log>';
const events = '<events isAccepting="false"><event id="A" label="Review" enabled="true" pending="true"/><event id="B" label="Approve" enabled="false"/></events>';
let injector: EnvironmentInjector;
function setup() {
  const request = vi.fn((_method: string, url: string) => of(
    url.endsWith('/graphs') ? '<graphs/>' : url.includes('/events?') ? events : log
  ));
  injector = createEnvironmentInjector([{provide: HttpClient, useValue: {request}}], null as unknown as EnvironmentInjector);
  return {state: runInInjectionContext(injector, () => new DcrService()), request};
}
afterEach(() => injector?.destroy());

describe('DCR state and API integration', () => {
  it('validates Basic credentials and clears them on logout', async () => {
    const {state, request} = setup();
    expect(await state.login('user', 'pass')).toBe(true);
    expect(request.mock.calls[0][0]).toBe('GET');
    const options = (request.mock.calls[0] as unknown as [string, string, {headers: {get(name: string): string}}])[2];
    expect(options.headers.get('Authorization')).toBe('Basic dXNlcjpwYXNz');
    state.logout();
    expect(state.signedIn()).toBe(false);
    expect(state.username()).toBe('');
    expect(state.selection()).toBeNull();
  });

  it('preserves trace order and duplicates, and exposes only enabled actions', async () => {
    const {state} = setup();
    await state.load('graph', 'sim');
    expect(state.history().map(item => item.id)).toEqual(['A', 'B', 'A']);
    expect(state.history()[0].label).toBe('Review');
    expect(state.events().map(item => item.id)).toEqual(['A']);
    expect(state.events()[0].pending).toBe(true);
    expect(state.accepting()).toBe(false);
  });

  it('loads executionResult with an anonymous runtime trace and JSON-wrapped event XML', async () => {
    const {state, request} = setup();
    const executionResult = `<executionResult><dcrgraph>
      <specification><resources><events><event id="definition-only"/></events></resources></specification>
      <runtime><marking><executed><event id="marking-only"/></executed></marking>
        <log><trace init="2026-11-24T16:44:41.8739760+00:00">
          <event id="A1" timestamp="2026-11-24T16:44:41.8739760+00:00" label="Check pending applications"/>
          <event id="A12" label="Distribute the unassigned applications"/><event id="A1"/>
        </trace></log>
      </runtime></dcrgraph><delta><enable><event id="delta-only"/></enable></delta></executionResult>`;
    const availability = `<events isAccepting="True">
      <event id="A1" enabled="true" pending="False" executed="True" roles="Hr manager" label="Check pending applications"/>
      <event id="A12" enabled="True" pending="TRUE" label="Distribute the unassigned applications"/>
      <event id="A2" enabled="False" pending="false"/>
    </events>`;
    request.mockImplementation((_method: string, url: string) => of(
      url.includes('/events?') ? JSON.stringify(availability) : executionResult
    ));
    await state.load('2016808', '2111323');
    expect(state.error()).toBe('');
    expect(state.ready()).toBe(true);
    expect(state.accepting()).toBe(true);
    expect(state.history().map(item => item.id)).toEqual(['A1', 'A12', 'A1']);
    expect(state.history()[0].timestamp).toBe('2026-11-24T16:44:41.8739760+00:00');
    expect(state.history()[2].label).toBe('Check pending applications');
    expect(state.events().map(item => item.id)).toEqual(['A1', 'A12']);
    expect(state.events()[1].pending).toBe(true);
    expect(state.events()[0]).toMatchObject({roles: 'Hr manager', executed: true});
    expect(state.events()[1]).toMatchObject({roles: '', executed: false});
    expect(request).toHaveBeenCalledTimes(2);
  });

  it('unwraps JSON string responses without manually unescaping XML attributes', async () => {
    const {state, request} = setup();
    request.mockImplementation((_method: string, url: string) => of(JSON.stringify(url.includes('/events?') ? events : log)));
    await state.load('graph', 'sim');
    expect(state.error()).toBe('');
    expect(state.history().map(item => item.id)).toEqual(['A', 'B', 'A']);
    expect(state.events()[0].label).toBe('Review');
  });

  it.each(['"<events broken', '<events>'])('reports malformed responses and leaves actions disabled: %s', async response => {
    const {state, request} = setup();
    request.mockImplementation((_method: string, url: string) => of(url.includes('/events?') ? response : log));
    await state.load('graph', 'sim');
    expect(state.error()).toContain('invalid');
    expect(state.canExecute()).toBe(false);
  });

  it('posts exactly once and then refreshes both panels', async () => {
    const {state, request} = setup();
    await state.load('graph', 'sim');
    request.mockClear();
    await state.execute(state.events()[0]);
    expect(request.mock.calls.map(call => call[0])).toEqual(['POST', 'GET', 'GET']);
    expect(request.mock.calls[0][1]).toBe('/api/graphs/graph/sims/sim/events/A');
    expect(state.ready()).toBe(true);
  });

  it('does not retry execution when the subsequent refresh fails', async () => {
    const {state, request} = setup();
    await state.load('graph', 'sim');
    request.mockClear();
    request.mockImplementation((method: string) => method === 'POST' ? of('') : throwError(() => new HttpErrorResponse({status: 0})));
    await state.execute(state.events()[0]);
    expect(request.mock.calls.filter(call => call[0] === 'POST')).toHaveLength(1);
    expect(state.error()).toContain('Executed Review, but could not refresh');
    expect(state.canExecute()).toBe(false);
  });

  it.each(['<log/>', '<executionResult><dcrgraph><runtime/></dcrgraph></executionResult>'])(
    'loads a new simulation without a trace as empty history: %s', async emptyLog => {
      const {state, request} = setup();
      await state.load('graph', 'existing');
      expect(state.history().length).toBeGreaterThan(0);
      request.mockImplementation((_method: string, url: string) => of(url.includes('/events?') ? events : emptyLog));
      await state.load('graph', 'new');
      expect(state.error()).toBe('');
      expect(state.history()).toEqual([]);
      expect(state.events().map(item => item.id)).toEqual(['A']);
      expect(state.ready()).toBe(true);
      expect(state.canExecute()).toBe(true);
    }
  );

  it('lists metadata in one request, sorts newest first, and reuses the list until refreshed', async () => {
    const {state, request} = setup();
    request.mockImplementation(() => of(`<log>
      <trace id="old" title="Older" created="2026-01-01T10:00:00Z" complete="true"/>
      <trace id="new" title="Current" created="2026-12-13T10:00:00Z" init="2026-12-13T09:00:00Z" complete="false"/>
      <trace id="unknown"/>
      <trace id="scenario" isScenario="true"/>
    </log>`));
    await state.listSimulations(' graph ');
    expect(request).toHaveBeenCalledTimes(1);
    expect(request.mock.calls[0][1]).toBe('/api/graphs/graph/sims?isScenario=false');
    expect(state.simulations().map(item => item.id)).toEqual(['new', 'old', 'unknown']);
    expect(state.simulations()[0]).toMatchObject({title: 'Current', completed: false, initialized: '2026-12-13T09:00:00Z'});
    expect(state.simulations()[1].completed).toBe(true);
    expect(state.simulations()[2].completed).toBeNull();
    await state.listSimulations('graph');
    expect(request).toHaveBeenCalledTimes(1);
    await state.listSimulations('graph', true);
    expect(request).toHaveBeenCalledTimes(2);
    state.logout();
    expect(state.simulations()).toEqual([]);
    expect(state.simulationsGraph()).toBe('');
  });

  it('fetches a new list for a different graph and handles an empty list', async () => {
    const {state, request} = setup();
    request.mockImplementation(() => of('<log/>'));
    await state.listSimulations('one');
    await state.listSimulations('two');
    expect(request).toHaveBeenCalledTimes(2);
    expect(state.simulationsGraph()).toBe('two');
    expect(state.simulations()).toEqual([]);
  });

  it('does not cache failed list requests and clears stale options', async () => {
    const {state, request} = setup();
    await state.listSimulations('one');
    request.mockImplementation(() => throwError(() => new HttpErrorResponse({status: 403})));
    await state.listSimulations('two');
    expect(state.simulationsGraph()).toBe('');
    expect(state.simulations()).toEqual([]);
    expect(state.error()).toContain('Access denied');
    await state.listSimulations('two');
    expect(request).toHaveBeenCalledTimes(3);
  });

  it('refuses to finish while current pending obligations remain', async () => {
    const {state, request} = setup();
    await state.load('graph', 'sim');
    request.mockClear();
    await state.finish();
    expect(state.error()).toContain('pending obligations remain');
    expect(request.mock.calls.map(call => call[0])).toEqual(['GET', 'GET']);
    expect(state.finished()).toBe(false);
    expect(state.ready()).toBe(true);
  });

  it('checks fresh state, finishes an accepting simulation once, and prevents further actions', async () => {
    const {state, request} = setup();
    await state.load('graph', 'sim');
    request.mockClear();
    request.mockImplementation((method: string, url: string) => of(method === 'PUT' ? ''
      : url.includes('/events?') ? events.replace('isAccepting="false"', 'isAccepting="True"') : log));
    await state.finish();
    expect(request.mock.calls.map(call => call[0])).toEqual(['GET', 'GET', 'PUT']);
    expect(request.mock.calls[2][1]).toBe('/api/graphs/graph/sims/sim?complete=true');
    expect(state.finished()).toBe(true);
    expect(state.canExecute()).toBe(false);
    await state.finish();
    await state.execute(state.events()[0]);
    expect(request).toHaveBeenCalledTimes(3);
    await state.load('graph', 'sim');
    expect(state.finished()).toBe(true);
    state.logout();
    expect(state.finished()).toBe(false);
  });

  it('keeps completion unconfirmed when the API rejects the PUT', async () => {
    const {state, request} = setup();
    await state.load('graph', 'sim');
    request.mockImplementation((method: string, url: string) => method === 'PUT'
      ? throwError(() => new HttpErrorResponse({status: 409}))
      : of(url.includes('/events?') ? events.replace('isAccepting="false"', 'isAccepting="true"') : log));
    await state.finish();
    expect(state.error()).toContain('HTTP 409');
    expect(state.finished()).toBe(false);
    expect(state.ready()).toBe(false);
  });

  it('keeps failed authentication on the login page', async () => {
    const {state, request} = setup();
    request.mockImplementation(() => throwError(() => new HttpErrorResponse({status: 401})));
    expect(await state.login('user', 'wrong')).toBe(false);
    expect(state.signedIn()).toBe(false);
    expect(state.busy()).toBe(false);
    expect(state.error()).toContain('Access denied');
  });
});
