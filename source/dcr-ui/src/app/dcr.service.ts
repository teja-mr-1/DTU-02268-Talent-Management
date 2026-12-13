import { Injectable, computed, inject, signal } from '@angular/core';
import { HttpClient, HttpErrorResponse, HttpHeaders } from '@angular/common/http';
import { firstValueFrom } from 'rxjs';

export interface DcrEvent { id: string; label: string; description: string; pending: boolean; roles: string; executed: boolean; }
export interface HistoryEntry { id: string; label: string; timestamp: string; }
export interface SimulationSummary { id: string; title: string; created: string; initialized: string; completed: boolean | null; }
interface Selection { graphId: string; simulationId: string; }

@Injectable({providedIn: 'root'})
export class DcrService {
  private readonly http = inject(HttpClient);
  private readonly base = '/api/graphs';
  private authorization = '';
  readonly signedIn = signal(false);
  readonly username = signal('');
  readonly busy = signal(false);
  readonly error = signal('');
  readonly status = signal('');
  readonly selection = signal<Selection | null>(null);
  readonly simulations = signal<SimulationSummary[]>([]);
  readonly simulationsGraph = signal('');
  readonly history = signal<HistoryEntry[]>([]);
  readonly events = signal<DcrEvent[]>([]);
  readonly accepting = signal(false);
  readonly ready = signal(false);
  private readonly finishedKeys = signal(new Set<string>());
  readonly finished = computed(() => {
    const selection = this.selection();
    return !!selection && (this.finishedKeys().has(JSON.stringify(selection)) ||
      (this.simulationsGraph() === selection.graphId &&
        this.simulations().some(item => item.id === selection.simulationId && item.completed === true)));
  });
  readonly canExecute = computed(() => this.ready() && !this.busy() && !this.finished());

  async login(username: string, password: string): Promise<boolean> {
    if (this.busy()) return false;
    this.busy.set(true);
    this.error.set('');
    try {
      if (!username.trim() || !password) throw new Error('Enter your username and password.');
      if (username.includes(':')) throw new Error('The username cannot contain a colon.');
      const bytes = new TextEncoder().encode(`${username.trim()}:${password}`);
      this.authorization = `Basic ${btoa(Array.from(bytes, byte => String.fromCharCode(byte)).join(''))}`;
      this.xml(await this.request('GET', this.base));
      this.username.set(username.trim());
      this.signedIn.set(true);
      return true;
    } catch (error) {
      this.authorization = '';
      this.error.set(this.message(error));
      return false;
    } finally { this.busy.set(false); }
  }

  logout(): void {
    this.authorization = '';
    this.signedIn.set(false);
    this.username.set('');
    this.selection.set(null);
    this.finishedKeys.set(new Set());
    this.simulations.set([]);
    this.simulationsGraph.set('');
    this.history.set([]);
    this.events.set([]);
    this.accepting.set(false);
    this.ready.set(false);
    this.error.set('');
    this.status.set('');
  }

  async listSimulations(graphId: string, force = false): Promise<void> {
    graphId = graphId.trim();
    if (this.busy()) return;
    if (!graphId) { this.error.set('Enter a graph ID.'); return; }
    if (!force && this.simulationsGraph() === graphId) return;
    this.busy.set(true);
    this.error.set('');
    this.status.set('');
    this.simulations.set([]);
    this.simulationsGraph.set('');
    try {
      const log = this.xml(await this.request('GET', `${this.base}/${encodeURIComponent(graphId)}/sims?isScenario=false`));
      if (log.documentElement.localName !== 'log') throw new Error('The API did not return a simulation list.');
      const simulations = Array.from(log.documentElement.children)
        .filter(item => item.localName === 'trace' && this.boolean(item.getAttribute('isScenario')) !== true && item.getAttribute('id'))
        .map(item => ({
          id: item.getAttribute('id')!, title: item.getAttribute('title') ?? '',
          created: item.getAttribute('created') ?? '', initialized: item.getAttribute('init') ?? '',
          completed: this.boolean(item.getAttribute('complete')) ?? this.boolean(item.getAttribute('completed'))
        }));
      const time = (item: SimulationSummary) => Date.parse(item.created || item.initialized) || 0;
      simulations.sort((a, b) => time(b) - time(a));
      this.simulations.set(simulations);
      this.simulationsGraph.set(graphId);
      this.status.set(`${simulations.length} simulations found.`);
    } catch (error) { this.error.set(this.message(error)); }
    finally { this.busy.set(false); }
  }

  async load(graphId: string, simulationId: string): Promise<void> {
    if (this.busy()) return;
    if (!graphId.trim() || !simulationId.trim()) {
      this.error.set('Enter both a graph ID and a simulation ID.');
      return;
    }
    this.busy.set(true);
    this.error.set('');
    this.status.set('');
    this.ready.set(false);
    this.selection.set({graphId: graphId.trim(), simulationId: simulationId.trim()});
    this.history.set([]);
    this.events.set([]);
    try { await this.refresh(); this.status.set('Simulation updated.'); }
    catch (error) { this.error.set(this.message(error)); }
    finally { this.busy.set(false); }
  }

  async finish(): Promise<void> {
    if (!this.selection() || !this.ready() || this.busy() || this.finished()) return;
    this.busy.set(true);
    this.error.set('');
    this.status.set('');
    this.ready.set(false);
    try {
      // Check current obligations, including pending actions that are not enabled.
      await this.refresh();
      if (!this.accepting()) {
        this.error.set('Cannot finish this simulation while pending obligations remain. Complete the required actions first.');
        return;
      }
      await this.request('PUT', `${this.simulationUrl()}?complete=true`);
      const selection = this.selection()!;
      this.finishedKeys.update(keys => new Set([...keys, JSON.stringify(selection)]));
      if (this.simulationsGraph() === selection.graphId) {
        this.simulations.update(items => items.map(item => item.id === selection.simulationId ? {...item, completed: true} : item));
      }
      this.status.set('Simulation finished.');
    } catch (error) {
      this.ready.set(false);
      this.error.set(`Could not finish the simulation. ${this.message(error)} Reload the simulation before trying again.`);
    } finally { this.busy.set(false); }
  }

  async execute(event: DcrEvent): Promise<void> {
    if (!this.canExecute() || !this.events().some(item => item.id === event.id)) return;
    this.busy.set(true);
    this.error.set('');
    this.status.set('');
    this.ready.set(false);
    let executed = false;
    try {
      await this.request('POST', `${this.simulationUrl()}/events/${encodeURIComponent(event.id)}`);
      executed = true;
      await this.refresh();
      this.status.set(`Executed ${event.label}.`);
    } catch (error) {
      this.error.set(executed
        ? `Executed ${event.label}, but could not refresh. Load the simulation again before continuing. ${this.message(error)}`
        : `${this.message(error)} Load the simulation again to get its current state.`);
    } finally { this.busy.set(false); }
  }

  private async refresh(): Promise<void> {
    const url = this.simulationUrl();
    const [logText, eventsText] = await Promise.all([
      this.request('GET', `${url}?Format=DCRXMLLog`),
      this.request('GET', `${url}/events?filter=all`)
    ]);
    const log = this.xml(logText);
    const state = this.xml(eventsText);
    const traces = Array.from(log.querySelectorAll('log > trace'));
    const trace = traces.find(item => item.getAttribute('id') === this.selection()!.simulationId)
      ?? (traces.length === 1 ? traces[0] : undefined);
    if (state.documentElement.localName !== 'events') throw new Error('The API did not return event availability.');
    const allEvents = Array.from(state.getElementsByTagName('event'));
    const labels = new Map(allEvents.map(item => [item.getAttribute('id'), item.getAttribute('label')]));
    // Preserve log order and repeated occurrences; executed flags are not a history.
    this.history.set(Array.from(trace?.getElementsByTagName('event') ?? []).map(item => ({
      id: item.getAttribute('id') ?? '',
      label: item.getAttribute('label') || labels.get(item.getAttribute('id')) || item.getAttribute('id') || 'Event',
      timestamp: item.getAttribute('timestamp') ?? ''
    })));
    this.events.set(allEvents.filter(item => this.boolean(item.getAttribute('enabled')) === true).map(item => ({
      id: item.getAttribute('id') ?? '', label: item.getAttribute('label') || item.getAttribute('id') || 'Event',
      roles: item.getAttribute('roles')?.trim() ?? '', executed: this.boolean(item.getAttribute('executed')) === true,
      description: item.getAttribute('description') ?? '', pending: this.boolean(item.getAttribute('pending')) === true
    })));
    this.accepting.set(this.boolean(state.documentElement.getAttribute('isAccepting')) === true);
    this.ready.set(true);
  }

  private simulationUrl(): string {
    const selection = this.selection()!;
    return `${this.base}/${encodeURIComponent(selection.graphId)}/sims/${encodeURIComponent(selection.simulationId)}`;
  }
  private request(method: 'GET' | 'POST' | 'PUT', url: string): Promise<string> {
    return firstValueFrom(this.http.request(method, url, {
      headers: new HttpHeaders({Authorization: this.authorization, Accept: 'application/xml'}),
      responseType: 'text', ...(method !== 'GET' ? {body: ''} : {}), timeout: 30000
    }));
  }
  private boolean(value: string | null): boolean | null {
    switch (value?.trim().toLowerCase()) {
      case 'true': return true;
      case 'false': return false;
      default: return null;
    }
  }
  private xml(text: string): XMLDocument {
    text = text.trim();
    // Some repository endpoints serialize their XML as a JSON string.
    if (text.startsWith('"')) {
      try {
        const decoded: unknown = JSON.parse(text);
        if (typeof decoded !== 'string') throw new Error();
        text = decoded;
      } catch { throw new Error('The DCR API returned invalid JSON-wrapped XML.'); }
    }
    const document = new DOMParser().parseFromString(text, 'application/xml');
    if (document.querySelector('parsererror')) throw new Error('The DCR API returned invalid XML.');
    return document;
  }
  private message(error: unknown): string {
    if (error instanceof HttpErrorResponse) {
      if (error.status === 401 || error.status === 403) return 'Access denied. Check your credentials and graph permissions.';
      if (error.status === 404) return 'Graph or simulation not found. Check both IDs.';
      if (error.status === 0) return 'Cannot reach the DCR API. Check your connection and the API proxy configuration.';
      return `DCR request failed (HTTP ${error.status}).`;
    }
    return error instanceof Error ? error.message : 'The request failed. Please try again.';
  }
}
