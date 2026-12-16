// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

// The Worker whose namespace `cluster-import.wd-test` imports from an instance's disk: a counter
// that also sets and runs alarms, so that the test can tell an object opened by a request from
// one an imported alarm woke.
export class Counter {
  constructor(state) {
    this.state = state;
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === '/set-alarm') {
      const at = Date.now() + Number(url.searchParams.get('ms') ?? 0);
      await this.state.storage.setAlarm(at);
      return new Response(JSON.stringify({ at }));
    }
    const count = ((await this.state.storage.get('count')) ?? 0) + 1;
    await this.state.storage.put('count', count);
    const fired = (await this.state.storage.get('fired')) ?? null;
    return new Response(JSON.stringify({ count, fired }));
  }

  async alarm() {
    await this.state.storage.put('fired', Date.now());
  }
}

export default {
  async fetch(request, env) {
    const id = env.COUNTER.idFromName('one');
    return env.COUNTER.get(id).fetch(request);
  },
};
