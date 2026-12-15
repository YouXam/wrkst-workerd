// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

// The Worker that `cluster-test.wd-test`'s `router` config routes to (`tenant/known`): it names
// itself, so that a request the router placed is told from one it did not.
export default {
  fetch() {
    return new Response('known');
  },
};
