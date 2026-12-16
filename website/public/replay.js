"use strict";

// Only in-memory flags. Each page can contribute at most one of each action.
const sent = new Set();
function count(event) {
  if (location.origin !== "https://yearwood.nheer.io" || navigator.doNotTrack === "1" ||
      navigator.globalPrivacyControl || navigator.webdriver || sent.has(event)) return;
  sent.add(event);
  fetch("/_events/" + event, {
    method: "POST", credentials: "omit", referrerPolicy: "no-referrer",
    headers: { "X-Site-Event": "1" }, keepalive: true, redirect: "error",
  }).catch(() => {});
}

function visible() {
  if (document.visibilityState !== "visible") return;
  count("view");
  document.removeEventListener("visibilitychange", visible);
}
document.addEventListener("visibilitychange", visible);
visible();

document.addEventListener("click", event => {
  const link = event.target.closest("a[data-event]");
  if (link) count(link.dataset.event);
});

const byId = id => document.getElementById(id);
const buyers = ["Ada", "Ben", "Cleo", "Dan"];
const labels = { Sold: "Sold", Full: "Sold out", Limit: "Over limit" };

function describe(step, rule, order) {
  if (!step) return "Three seats are available. Each buyer can have at most two. Play the sale or pick a request to jump ahead.";
  if (step === 1) return "Ada buys one ticket. Both rules accept this request. Yearwood branches here, before the next order.";
  if (step === 2) return rule === "original"
    ? "Ada owns one ticket and asks for two more. The shop checks only the one she owns and sells her both."
    : "Ada’s order would bring her total to three. The new rule declines the whole order, leaving two seats free.";
  if (step < 6) {
    const name = buyers[order.request.buyer];
    return order[rule].decision === "Sold"
      ? name + " gets a seat that went to Ada in the original sale."
      : name + " asks for a ticket. All three seats have already sold.";
  }
  return rule === "original"
    ? "Ada got all three tickets. Switch to the fixed rule to replay the same orders with the two-ticket limit enforced."
    : "Ada, Ben and Cleo each get a seat. Three decisions changed. Switch back to see the original sale, still intact.";
}

function start({requests}) {
  const rules = document.querySelectorAll("[data-rule]");
  const scrub = byId("scrub");
  const play = byId("play");
  let rule = "original";
  let step = requests.length;
  let timer;

  const rows = requests.map(({request}, index) => {
    const row = document.createElement("button");
    const number = document.createElement("span");
    number.textContent = String(request.id).padStart(2, "0");
    row.append(number, buyers[request.buyer] + " × " + request.quantity, document.createElement("b"));
    row.addEventListener("click", () => jump(index + 1));
    byId("orders").append(row);
    return row;
  });

  function render() {
    const order = requests[step - 1];
    const state = order?.[rule];
    const owners = state ? state.seats.flatMap((count, i) => Array(count).fill(i)) : [];
    byId("tickets").replaceChildren();
    for (let i = 0; i < 3; i++) {
      const owner = owners[i];
      const ticket = document.createElement("div");
      ticket.className = owner === undefined ? "ticket empty" : "ticket";
      ticket.dataset.owner = owner ?? "";
      const number = document.createElement("small");
      number.textContent = "SEAT 0" + (i + 1);
      const name = document.createElement("strong");
      name.textContent = buyers[owner] ?? "Open";
      ticket.append(number, name, document.createElement("i"));
      byId("tickets").append(ticket);
    }
    byId("version").textContent = (rule === "original" ? "Original" : "Replay") + " / v" + (state?.version ?? 0);
    byId("count").textContent = owners.length + " of 3 sold";
    byId("summary").textContent = describe(step, rule, order);
    byId("progress").textContent = step + " / " + requests.length;
    rows.forEach((row, i) => {
      const decision = requests[i][rule].decision;
      row.lastChild.textContent = i < step ? labels[decision] : "Pending";
      row.lastChild.className = i < step ? decision.toLowerCase() : "";
      row.setAttribute("aria-current", i + 1 === step ? "step" : "false");
    });
    rules.forEach(button => button.setAttribute("aria-pressed", button.dataset.rule === rule));
    scrub.value = step;
    scrub.setAttribute("aria-valuetext", step + " of " + requests.length + " requests");
    byId("prev").disabled = step === 0;
    byId("next").disabled = step === requests.length;
    play.textContent = timer ? "Pause" : step && step < requests.length ? "Resume" : "Play sale";
  }

  function pause() {
    clearInterval(timer);
    timer = null;
  }

  function jump(index) {
    if (index !== step) count("engage");
    pause();
    step = index;
    render();
  }

  rules.forEach(button => button.addEventListener("click", () => {
    if (rule !== button.dataset.rule) {
      count("engage");
      count("compare");
    }
    rule = button.dataset.rule;
    jump(step);
  }));
  scrub.max = requests.length;
  scrub.addEventListener("input", () => jump(scrub.valueAsNumber));
  byId("reset").onclick = () => {
    rule = "original";
    pause();
    step = 0;
    render();
  };
  byId("prev").onclick = () => jump(step - 1);
  byId("next").onclick = () => jump(step + 1);
  play.onclick = () => {
    if (timer) return jump(step);
    count("engage");
    count("play");
    if (step === requests.length) step = 0;
    function advance() {
      step++;
      if (step === requests.length) {
        count("complete");
        pause();
      }
      render();
    }
    timer = setInterval(advance, 3500);
    advance();
  };
  render();
  byId("lab").hidden = false;
  byId("loading").hidden = true;
}

fetch("/sale.json").then(response => response.json()).then(start).catch(() => {
  byId("loading").prepend("The replay couldn’t load. ");
});

if (navigator.clipboard) {
  const copy = byId("copy");
  copy.hidden = false;
  copy.onclick = async () => {
    try {
      await navigator.clipboard.writeText(byId("commands").textContent);
      count("copy");
      copy.textContent = "Copied";
    } catch {
      copy.textContent = "Select the commands to copy";
    }
    setTimeout(() => { copy.textContent = "Copy"; }, 2500);
  };
}
