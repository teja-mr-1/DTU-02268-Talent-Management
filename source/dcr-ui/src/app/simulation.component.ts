import { Component, inject } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { Router } from '@angular/router';
import { DcrService, SimulationSummary } from './dcr.service';
@Component({selector: 'app-simulation', imports: [FormsModule], template: `
  <header><a class="brand" href="/">DTU <span>DCR simulations</span></a>
    <div class="account"><span>{{ state.username() }}</span><button class="button secondary" (click)="logout()" [disabled]="state.busy()">Sign out</button></div>
  </header>
  <main><p class="eyebrow">DCR / SIMULATION</p><h1>Simulation workspace</h1>
    <p class="intro">Follow the execution history and choose the next action.</p>
    <form class="panel toolbar" (ngSubmit)="state.listSimulations(graphId)">
      <label for="graph">Graph ID<input id="graph" name="graph" [(ngModel)]="graphId" required [disabled]="state.busy()"></label>
      <button class="button" type="submit" [disabled]="state.busy() || !graphId.trim()">Find simulations</button>
      @if (state.simulationsGraph() === graphId.trim()) {
        <button class="button secondary" type="button" (click)="state.listSimulations(graphId, true)" [disabled]="state.busy()">Refresh list</button>
      }
    </form>
    @if (state.simulationsGraph() === graphId.trim()) {
      <section class="panel picker" aria-labelledby="picker-title">
        <div class="panel-heading"><h2 id="picker-title">Simulations</h2><span class="badge">{{ state.simulations().length }}</span></div>
        <div class="picker-body">
          @if (state.simulations().length) {
            <label for="simulation-picker">Choose a simulation · newest first
              <select id="simulation-picker" [ngModel]="simulationId" (ngModelChange)="chooseSimulation($event)" [disabled]="state.busy()">
                <option value="">Select a simulation</option>
                @for (simulation of state.simulations(); track simulation.id) {
                  <option [value]="simulation.id">{{ simulationLabel(simulation) }}</option>
                }
              </select>
            </label>
          } @else { <p class="muted">No simulations found for this graph.</p> }
        </div>
      </section>
    }
    <div aria-live="polite" role="status">@if (state.status()) { <p class="notice">{{ state.status() }}</p> }</div>
    @if (state.error()) { <p class="error notice" role="alert">{{ state.error() }}</p> }
    @if (state.selection(); as selection) {
      <div class="selection"><span>Graph {{ selection.graphId }} / Simulation {{ selection.simulationId }}</span>
        <button class="button secondary" type="button" (click)="state.load(selection.graphId, selection.simulationId)" [disabled]="state.busy()">Reload simulation</button>
        <button class="button" type="button" (click)="state.finish()" [disabled]="!state.ready() || state.busy() || state.finished()">{{ state.finished() ? 'Simulation finished' : 'Finish simulation' }}</button>
        @if (state.ready()) { <span class="badge">{{ state.accepting() ? 'Accepting · no pending obligations' : 'Pending obligations remain' }}</span> }
      </div>
    }
    <div class="columns" [attr.aria-busy]="state.busy()">
      <section class="panel" aria-labelledby="history-title"><div class="panel-heading"><h2 id="history-title">Execution history</h2><span class="badge">{{ state.history().length }}</span></div>
        <ol class="history">@for (entry of state.history(); track $index) {
          <li><div><strong>{{ entry.label }}</strong><span class="muted">{{ entry.id }}</span>
            @if (entry.timestamp) { <time [attr.datetime]="entry.timestamp">{{ entry.timestamp }}</time> }</div></li>
        }</ol>
        @if (!state.history().length) { <p class="empty">{{ state.ready() ? 'No actions have been executed yet.' : 'Load a simulation to see its ordered history.' }}</p> }
      </section>
      <section class="panel" aria-labelledby="events-title"><div class="panel-heading"><h2 id="events-title">Available actions</h2><span class="badge">{{ state.events().length }}</span></div>
        <div class="event-list">@for (event of state.events(); track event.id) {
          <button class="event" [class.executed]="event.executed" type="button" (click)="state.execute(event)" [disabled]="!state.canExecute()">
            <span><strong>{{ event.label }}</strong><span class="muted">{{ event.id }}</span>
              <span class="responsible">Responsible: {{ event.roles || 'No role specified' }}</span>
              @if (event.executed) { <span class="badge executed-badge">✓ Executed</span> }
              @if (event.description) { <span class="description" [innerHTML]="event.description"></span> }
              @if (event.pending) { <span class="badge pending-badge">Pending</span> }
            </span><span class="execute">Execute →</span>
          </button>
        }</div>
        @if (!state.events().length) { <p class="empty">{{ state.ready() ? 'No actions are currently enabled.' : 'Load a simulation to see available actions.' }}</p> }
      </section>
    </div>
  </main>`})
export class SimulationComponent {
  readonly state = inject(DcrService);
  private readonly router = inject(Router);
  graphId = this.state.selection()?.graphId ?? '2016808';
  simulationId = this.state.selection()?.simulationId ?? '';
  async chooseSimulation(id: string): Promise<void> {
    this.simulationId = id;
    if (id) await this.state.load(this.graphId, id);
  }
  simulationLabel(simulation: SimulationSummary): string {
    const format = (value: string) => {
      const date = new Date(value);
      return Number.isNaN(date.getTime()) ? value : date.toLocaleString();
    };
    const parts = [simulation.title || 'Untitled', `ID ${simulation.id}`];
    if (simulation.created) parts.push(`Created ${format(simulation.created)}`);
    if (simulation.initialized) parts.push(`Started ${format(simulation.initialized)}`);
    if (!simulation.created && !simulation.initialized) parts.push('Start time unavailable');
    return parts.join(' · ');
  }
  async logout(): Promise<void> { this.state.logout(); await this.router.navigateByUrl('/login'); }
}
