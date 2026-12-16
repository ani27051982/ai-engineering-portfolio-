---
id: prod-quickstart
title: Getting started with Wavelet
category: product
tags: wavelet, quickstart, cli
---
This guide takes you from sign-up to your first delivered event in about ten minutes.

## Install the CLI

Install the Wavelet CLI with your package manager, then run `wavelet login`, which opens a browser to authenticate and stores a token in your system keychain.

## Create a pipeline

Run `wavelet init` in an empty directory. It writes a `wavelet.yaml` file with an example webhook source, a pass-through pipeline and a console sink. Run `wavelet deploy` to create them in your default workspace.

## Send a test event

Run `wavelet send --source example '{"hello": "world"}'`. The event appears in the console sink within a few seconds; run `wavelet tail example-sink` to watch it arrive.

## Next steps

Replace the console sink with a real destination from the connector catalogue, add a transform, and set up alerts for delivery failures in the workspace settings.
