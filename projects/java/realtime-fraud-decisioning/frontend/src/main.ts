// Angular entry point that bootstraps the root App component with the
// application config.
//
// Author: Animesh Kumar Dubey

import { bootstrapApplication } from '@angular/platform-browser';
import { appConfig } from './app/app.config';
import { App } from './app/app';

bootstrapApplication(App, appConfig).catch((err) => console.error(err));
