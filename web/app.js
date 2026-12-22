(function () {
  const badge = document.getElementById("wasmStatus");
  const term = document.getElementById("terminalOut");
  const fanoutBadge = document.getElementById("fanoutBadge");
  const subjEl = document.getElementById("pubSubject");
  const replyEl = document.getElementById("replyTo");
  const burstEl = document.getElementById("burstCount");
  const payloadEl = document.getElementById("payloadText");

  const presets = {
    "eu-created": { subj: "orders.eu.created", reply: "", burst: "4", payload: '{"order_id":"ord-2026","region":"eu"}' },
    "us-created": { subj: "orders.us.created", reply: "", burst: "4", payload: '{"order_id":"ord-2027","region":"us"}' },
    "eu-refund": { subj: "orders.eu.refund.v2", reply: "", burst: "2", payload: '{"refund_id":"rf-99","status":"settled"}' },
    "req-reply": { subj: "orders.eu.created", reply: "_INBOX.req42", burst: "2", payload: '{"rpc":"reserve_inventory"}' }
  };

  document.querySelectorAll("[data-preset]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const p = presets[btn.dataset.preset];
      if (!p) return;
      subjEl.value = p.subj;
      replyEl.value = p.reply;
      burstEl.value = p.burst;
      payloadEl.value = p.payload;
      publishNow();
    });
  });

  function publishNow() {
    if (typeof window.jmjDemoDispatch !== "function") return;
    const res = JSON.parse(window.jmjDemoDispatch(JSON.stringify({
      pub_subject: subjEl.value,
      reply_to: replyEl.value,
      burst_count: parseInt(burstEl.value || "4", 10),
      payload: payloadEl.value
    })));

    const m = res.metrics || {};
    fanoutBadge.textContent = m.published_msgs + " PUB -> " + m.delivered_msgs + " MSG";
    term.textContent =
      ";; Server Greeting:\n" + res.info_banner +
      "\n\n;; Subscriber Wire MSG Frames:\n" + (res.transcript || "(no matching subscribers)");

    document.getElementById("mPub").textContent = m.published_msgs || 0;
    document.getElementById("mDeliv").textContent = m.delivered_msgs || 0;
    document.getElementById("mSubs").textContent = m.active_subs || 0;
    document.getElementById("mBytes").textContent = m.published_bytes || 0;
  }

  document.getElementById("pubBtn").addEventListener("click", publishNow);

  async function bootWasm() {
    try {
      const go = new Go();
      const result = await WebAssembly.instantiateStreaming(fetch("./demo.wasm"), go.importObject);
      go.run(result.instance);
      badge.textContent = "Go 1.27 WASM Active";
      badge.classList.add("ready");
      publishNow();
    } catch (err) {
      badge.textContent = "WASM Load Failed";
      term.textContent = "Unable to load demo.wasm: " + err.message;
    }
  }

  bootWasm();
})();
