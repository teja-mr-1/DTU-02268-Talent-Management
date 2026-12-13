import { Component, inject } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { Router } from '@angular/router';
import { DcrService } from './dcr.service';
@Component({selector: 'app-login', imports: [FormsModule], template: `
  <header><a class="brand" href="/">DTU <span>DCR simulations</span></a><span>Simulation workspace</span></header>
  <main class="login"><p class="eyebrow">DCR / SIGN IN</p><h1>Sign in to DCR</h1>
    <p class="intro">Use your DCR Graphs account to open and run a simulation.</p>
    <section class="panel"><div class="panel-heading"><h2>Your account</h2></div>
      <form class="login-form" (ngSubmit)="login()">
        <label for="username">Username<input id="username" name="username" [(ngModel)]="username" autocomplete="username" required [disabled]="state.busy()"></label>
        <label for="password">Password<input id="password" name="password" [(ngModel)]="password" type="password" autocomplete="current-password" required [disabled]="state.busy()"></label>
        @if (state.error()) { <p class="error" role="alert">{{ state.error() }}</p> }
        <button class="button" type="submit" [disabled]="state.busy() || !username.trim() || !password">{{ state.busy() ? 'Signing in…' : 'Sign in' }}</button>
      </form>
    </section>
  </main>`})
export class LoginComponent {
  readonly state = inject(DcrService);
  private readonly router = inject(Router);
  username = '';
  password = '';
  async login(): Promise<void> {
    if (await this.state.login(this.username, this.password)) {
      this.password = '';
      await this.router.navigateByUrl('/simulation');
    }
  }
}
