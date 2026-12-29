"use strict";
const main = document.getElementById("main");
const message = document.getElementById("message");
let data = null;
let person = null; // only used by the local demo

// Every value from the server goes in as text, never as HTML.
function el(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(props)) {
    if (key.startsWith("on")) node.addEventListener(key.slice(2), value);
    else if (key in node) node[key] = value;
    else node.setAttribute(key, value);
  }
  node.append(...children.filter((c) => c !== null && c !== undefined));
  return node;
}

function say(text, good = false) {
  message.textContent = text;
  message.className = good ? "good" : "";
  message.hidden = !text;
}

async function call(path, options = {}) {
  const headers = { "Content-Type": "application/json", "X-Requested-With": "safetoswitch" };
  if (person) headers["X-Demo-User"] = person;
  const response = await fetch(path, { ...options, headers });
  const body = await response.json().catch(() => ({}));
  if (!response.ok) {
    throw new Error(typeof body.detail === "string" ? body.detail : "The app could not answer. Try again.");
  }
  return body;
}

const TONE = { Approved: "ok", Blocked: "bad", Rejected: "bad", Replaced: "muted" };
const tone = (status) => TONE[status] || "wait";
const short = (table) => table.split(".").pop();
const time = (iso) => iso.slice(0, 16).replace("T", " ") + " UTC";
const DID = { approve: "Approved", reject: "Rejected" };

function table(head, rows) {
  return el("div", { className: "scroll" },
    el("table", {},
      el("thead", {}, el("tr", {}, ...head.map((h) => el("th", { textContent: h })))),
      el("tbody", {}, ...rows.map((r) => el("tr", {}, ...r.map((c) => el("td", {}, c)))))));
}

const statusText = (s) => el("span", { className: `status ${tone(s)}`, textContent: s });
const link = (c) => el("a", { href: `#${c.id}`, textContent: short(c.new_table) });

function historyTable(events, withTable) {
  const head = ["When", ...(withTable ? ["Table"] : []), "Who", "Role", "Decision", "Corrections accepted", "Note"];
  return table(head, events.map((e) => [
    el("span", { className: "when", textContent: time(e.decided_at) }),
    ...(withTable ? [el("a", { href: `#${e.certificate_id}`, textContent: short(e.new_table) })] : []),
    e.decided_by, e.role, DID[e.decision] || e.decision, e.accepted_fixes.join(", ") || "None", e.note || "None",
  ]));
}

function showList() {
  const needsSomeone = (c) => /^(Waiting|Needs)/.test(c.status);
  const current = data.certificates.filter((c) => c.newest).sort((a, b) => needsSomeone(b) - needsSomeone(a));
  const older = data.certificates.filter((c) => !c.newest);
  const rows = (list) => list.map((c) => [link(c), el("span", { className: "when", textContent: c.issued_at }), statusText(c.status), c.summary]);
  const head = ["New table", "Certified", "Status", "Summary"];
  main.replaceChildren(
    el("h2", { textContent: "Cutovers" }),
    current.length
      ? table(head, rows(current))
      : el("p", { className: "muted", textContent: "No certificates yet. Run the certify job, then reload this page." }),
    el("h3", { textContent: "Sign-off history" }),
    data.history.length
      ? historyTable(data.history, true)
      : el("p", { className: "muted", textContent: "No decisions yet." }));
  if (older.length) {
    main.append(el("details", {}, el("summary", { textContent: `Earlier certificates (${older.length})` }), table(head, rows(older))));
  }
}

function roleBox(role, title, history) {
  const latest = history.find((e) => e.role === role);
  return el("div", { className: "role" },
    el("h4", { textContent: title }),
    latest
      ? el("p", {}, el("span", { className: `status ${latest.decision === "approve" ? "ok" : "bad"}`, textContent: DID[latest.decision] }),
          ` by ${latest.decided_by}, ${time(latest.decided_at)}`)
      : el("p", { className: "muted", textContent: "No decision yet" }));
}

function decisionForm(cert, detail, history) {
  const boxes = detail.pending_fixes.map((f) => el("input", { type: "checkbox", value: f.id }));
  const fixes = el("div", {},
    ...detail.pending_fixes.map((f, i) => el("label", {}, boxes[i], `I accept ${f.id}: ${f.found}`)));
  const role = el("select", { ariaLabel: "Sign as" },
    ...data.roles.map((r) => el("option", { value: r, textContent: r })));
  const note = el("textarea", { maxLength: 2000 });
  const buttons = [];
  const send = (decision) => async () => {
    buttons.forEach((b) => { b.disabled = true; });
    say("");
    const target = `/api/certificates/${cert.id}/decisions`;
    const accepted_fixes = boxes.filter((b) => b.checked).map((b) => b.value);
    try {
      await call(target, { method: "POST", body: JSON.stringify({ role: role.value, decision, note: note.value, accepted_fixes }) });
      await load();
      say(`${DID[decision]} as ${role.value}.`, true);
    } catch (error) {
      say(error.message);
      buttons.forEach((b) => { b.disabled = false; });
    }
  };
  buttons.push(
    el("button", { type: "button", className: "primary", textContent: "Approve", onclick: send("approve") }),
    el("button", { type: "button", textContent: "Reject", onclick: send("reject") }));
  const [approve, reject] = buttons;
  const standing = el("p");
  const update = () => {
    // Only offer what would change the decision this role has already made.
    const mine = history.find((e) => e.role === role.value && e.decided_by === data.user);
    const latest = history.find((e) => e.role === role.value);
    const repeat = mine && mine === latest ? mine.decision : null;
    standing.textContent = repeat ? `You have ${repeat === "approve" ? "approved" : "rejected"} this. You can still change your decision.` : "";
    standing.hidden = !repeat;
    approve.hidden = repeat === "approve";
    reject.hidden = repeat === "reject";
    fixes.hidden = role.value !== "consumer" || approve.hidden;
  };
  role.addEventListener("change", update);
  update();
  return el("form", { onsubmit: (e) => e.preventDefault() },
    el("label", {}, "Sign as ", role), standing, fixes,
    el("label", {}, "Note (required to reject)", note),
    el("div", { className: "buttons" }, ...buttons));
}

async function showCertificate(id) {
  const cert = data.certificates.find((c) => c.id === id);
  if (!cert) {
    main.replaceChildren(el("p", { textContent: "That certificate does not exist." }), el("a", { href: "#", textContent: "All cutovers" }));
    return;
  }
  const history = data.history.filter((e) => e.certificate_id === id);
  const action = el("div", {}, el("p", { className: "muted", textContent: "Checking the evidence and both tables." }));
  const versions = cert.new_version === null ? "" : ` Versions compared: old ${cert.old_version}, new ${cert.new_version}.`;
  const color = { "READY FOR SIGN-OFF": "ok", "NEEDS ACCEPTANCE": "wait", "KEEP RUNNING": "wait" }[cert.verdict] || "";
  main.replaceChildren(
    el("p", {}, el("a", { href: "#", textContent: "All cutovers" })),
    el("h2", { textContent: cert.new_table }),
    el("p", { className: "muted", textContent: `Replaces ${cert.old_table}. Certified ${cert.issued_at}.${versions}` }),
    el("div", { className: `verdict ${color}` }, el("strong", { textContent: cert.verdict }), el("p", { textContent: cert.summary })),
    el("h3", {}, "Sign-off: ", statusText(cert.status)),
    el("div", { className: "roles" }, roleBox("owner", "Table owner", history), roleBox("consumer", "Consumer", history)),
    action,
    el("h3", { textContent: "History" }),
    history.length ? historyTable(history, false) : el("p", { className: "muted", textContent: "No decisions yet." }),
    el("h3", { textContent: "Evidence" }),
    el("iframe", { src: `/api/certificates/${id}/page`, title: "Certificate", sandbox: "" }));

  let detail;
  try {
    detail = await call(`/api/certificates/${id}`);
  } catch (error) {
    action.replaceChildren(el("p", { className: "bad", textContent: error.message }));
    return;
  }
  const parts = [];
  if (detail.changed_tables.length) {
    parts.push(el("p", { className: "bad", textContent: `Changed since it was certified: ${detail.changed_tables.join(", ")}. It has to be certified again before anyone approves it.` }));
  }
  if (cert.status === "Blocked") parts.push(el("p", { textContent: "A blocked certificate cannot be signed. Fix the table and certify it again." }));
  else if (cert.status === "Keep running") parts.push(el("p", { textContent: "This parallel run is too short to sign. Certify it again after more days." }));
  else if (!cert.newest) parts.push(el("p", { textContent: "A newer certificate exists for this table." }));
  else if (!data.roles.length) parts.push(el("p", { textContent: "You can read this, but you are not listed as an approver." }));
  else parts.push(decisionForm(cert, detail, history));
  action.replaceChildren(...parts);
}

function route() {
  say("");
  const id = location.hash.slice(1);
  if (id) showCertificate(id);
  else showList();
}

async function load() {
  data = await call("/api/certificates");
  const who = document.getElementById("who");
  const roles = data.roles.join(" and ") || "read only";
  if (person) {
    const people = await call("/api/people");
    const pick = el("select", { ariaLabel: "Demo user", onchange: () => { person = pick.value; start(); } },
      ...people.map((p) => el("option", { value: p, textContent: p, selected: p === person })));
    who.replaceChildren(el("label", {}, "Demo user ", pick, ` (${roles})`));
  } else who.textContent = `${data.user} (${roles})`;
  route();
}

async function start() {
  try {
    if (!person) person = (await call("/api/people"))[0] || null;
    await load();
  } catch (error) {
    main.replaceChildren(el("p", { textContent: "The certificates could not be loaded." }), el("button", { textContent: "Try again", onclick: start }));
    say(error.message);
  }
}

window.addEventListener("hashchange", () => data && route());
start();
