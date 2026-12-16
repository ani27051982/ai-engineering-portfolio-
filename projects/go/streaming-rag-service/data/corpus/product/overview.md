---
id: prod-overview
title: Wavelet product overview
category: product
tags: wavelet, concepts, plans
---
Wavelet is Larkspur's hosted event pipeline. It collects events from sources, transforms them and delivers them to sinks in real time.

## Core concepts

A workspace holds everything for one customer environment. A source is where events come from, such as a database change stream or a webhook. A pipeline is an ordered list of transforms applied to each event. A sink is where events are delivered, such as a warehouse or an object store.

## Plans

Wavelet has three plans. Starter is for small teams and includes one workspace and three pipelines. Team includes five workspaces, unlimited pipelines and email support with a one business day response. Enterprise adds single sign-on, a 99.95 percent uptime commitment, dedicated support with a one hour response for urgent issues and custom limits.

## Delivery guarantees

Wavelet delivers every event at least once. Each event carries a stable `event_id`, so sinks can deduplicate. Ordering is guaranteed per partition key within a pipeline.
