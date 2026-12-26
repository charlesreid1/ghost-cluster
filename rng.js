// Named seeds: a readable name hashed by FNV-1a into a mulberry32 generator.
// Loads as a script tag in the browser and through require in Node.
(function (root) {
  "use strict";
  const G = root.Ghost || (root.Ghost = {});

  function fnv1a(str) {
    let h = 0x811c9dc5;
    for (let i = 0; i < str.length; i++) { h ^= str.charCodeAt(i); h = Math.imul(h, 0x01000193) >>> 0; }
    return h >>> 0;
  }

  function mulberry32(a) {
    return function () {
      a |= 0; a = a + 0x6D2B79F5 | 0;
      let t = Math.imul(a ^ a >>> 15, 1 | a);
      t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t;
      return ((t ^ t >>> 14) >>> 0) / 4294967296;
    };
  }

  class Rng {
    constructor(name) { this.name = name; this.next = mulberry32(fnv1a(name)); }
    uniform(a, b) { return a + (b - a) * this.next(); }
    chance(p) { return this.next() < p; }
    exp(mean) { return -mean * Math.log(1 - this.next()); }
    normal() {
      const u = 1 - this.next(), v = this.next();
      return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * v);
    }
    // A lognormal draw with the given mean: the median is mean * exp(-sigma^2 / 2).
    lognormalMean(mean, sigma) { return mean * Math.exp(sigma * this.normal() - sigma * sigma / 2); }
    // pairs: [[value, weight], ...]
    weighted(pairs) {
      let total = 0;
      for (const p of pairs) total += p[1];
      let x = this.next() * total;
      for (const p of pairs) { x -= p[1]; if (x < 0) return p[0]; }
      return pairs[pairs.length - 1][0];
    }
    hex(n) {
      let s = "";
      for (let i = 0; i < n; i++) s += "0123456789abcdef"[Math.floor(this.next() * 16)];
      return s;
    }
  }

  Object.assign(G, { fnv1a, mulberry32, Rng });
  if (typeof module !== "undefined") module.exports = G;
})(typeof globalThis !== "undefined" ? globalThis : this);
