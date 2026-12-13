import { Component, inject } from '@angular/core';
import { bootstrapApplication } from '@angular/platform-browser';
import { provideHttpClient } from '@angular/common/http';
import { RouterOutlet, provideRouter, CanActivateFn, Router } from '@angular/router';
import { DcrService } from './app/dcr.service';
import { LoginComponent } from './app/login.component';
import { SimulationComponent } from './app/simulation.component';
const authenticated: CanActivateFn = () => inject(DcrService).signedIn() || inject(Router).createUrlTree(['/login']);
@Component({selector: 'app-root', imports: [RouterOutlet], template: '<router-outlet />'})
class AppComponent {}
bootstrapApplication(AppComponent, {providers: [provideHttpClient(), provideRouter([
  {path: 'login', component: LoginComponent},
  {path: 'simulation', component: SimulationComponent, canActivate: [authenticated]},
  {path: '**', redirectTo: 'simulation'}
])]}).catch(console.error);
