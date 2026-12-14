"""Drives the management UI in headless Chromium: login, every page, and the
forms that declare, bind, publish, get, purge and delete, plus user, vhost,
policy and limit administration, tracing, shovels and federation. Fails on any JavaScript error or unexpected
HTTP error. Set SHOTS to a directory to keep full-page screenshots."""
import os, sys, time
from playwright.sync_api import sync_playwright
base = os.environ.get("UI_URL", "http://bunnymq:15672")
shots = os.environ.get("SHOTS")
errors = []
with sync_playwright() as p:
    b = p.chromium.launch()
    page = b.new_page(viewport={"width": 1440, "height": 1000})
    page.on("console", lambda m: m.type in ("error", "warning") and errors.append(f"console {m.type}: {m.text} @ {page.url}"))
    page.on("pageerror", lambda e: errors.append(f"pageerror: {e} @ {page.url}"))
    page.on("response", lambda r: r.status >= 400 and errors.append(f"HTTP {r.status} {r.request.method} {r.url}"))
    page.goto(base + "/")
    page.fill("input[name=user]", "guest"); page.fill("input[name=password]", "wrong"); page.click("button")
    page.wait_for_selector(".error"); print("bad login:", page.inner_text(".error"))
    errors.clear()
    page.fill("input[name=user]", "guest"); page.fill("input[name=password]", "guest"); page.click("button")
    page.wait_for_selector("#tabs"); time.sleep(1)
    def shot(name):
        time.sleep(0.8)
        if shots:
            page.screenshot(path=f"{shots}/{name}.png", full_page=True)
    def go(h, name):
        page.goto(base + "/#/" + h); page.wait_for_selector("#view > :not(.loading)"); shot(name)
    go("overview", "01-overview")
    # declare a queue via form
    go("queues", "02-queues")
    page.click("text=Add a new queue")
    page.fill("form[data-form=add] input[name=name]", "ui.test.q")
    page.click("form[data-form=add] button.link[data-arg=x-max-length]")
    page.locator("form[data-form=add] .argrow .v").first.fill("100")
    page.click("form[data-form=add] button:has-text('Add queue')"); page.wait_for_selector("text=ui.test.q"); shot("03-queue-added")
    time.sleep(1); page.click("text=Add a new queue"); page.select_option("select[data-change=qtype]", "stream"); shot("03b-stream-form")
    page.goto(base + "/#/queues/%2F/ui.test.q"); page.wait_for_selector("text=Get messages")
    page.click("text=Publish message")
    page.fill("form[data-form=publish] textarea", "hello from the UI")
    page.click("form[data-form=publish] button:has-text('Publish message')"); time.sleep(0.5)
    page.fill("form[data-form=get] input[name=count]", "2")
    page.click("form[data-form=get] button.button"); page.wait_for_selector(".message"); shot("04-queue-get")
    # binding
    page.fill("form[data-form=bind] input[name=source]", "amq.direct"); page.fill("form[data-form=bind] input[name=routing_key]", "rk1")
    page.click("form[data-form=bind] button.button"); page.wait_for_selector("text=rk1"); shot("05-queue-bound")
    go("exchanges", "06-exchanges")
    go("exchanges/%2F/amq.direct", "07-exchange")
    page.click("text=Publish message")
    page.fill("form[data-form=publish] input[name=routing_key]", "rk1")
    page.fill("form[data-form=publish] textarea", "via amq.direct")
    page.click("form[data-form=publish] button:has-text('Publish message')"); time.sleep(0.5)
    page.click("button[data-action=unbind]"); page.click("dialog button[value=ok]"); time.sleep(0.5); shot("08-unbound")
    go("exchanges/%2F/amq.default", "09-default-ex")
    go("connections", "10-connections")
    go("channels", "11-channels")
    go("protocols", "12-protocols")
    go("admin/users", "13-users")
    page.click("text=Add a user")
    page.fill("form[data-form=add] input[name=name]", "ui-user")
    page.fill("form[data-form=add] input[name=password]", "pw"); page.fill("form[data-form=add] input[name=confirm]", "pw")
    page.click("form[data-form=add] button[data-tag=monitoring]")
    page.click("form[data-form=add] button:has-text('Add user')"); page.wait_for_selector("text=ui-user")
    go("admin/users/ui-user", "14-user")
    page.click("form[data-form=setPerm] button.button"); time.sleep(0.5)
    page.fill("form[data-form=limit] input[name=value]", "5"); page.click("form[data-form=limit] button.button"); time.sleep(0.5)
    page.click("form[data-form=update] button.button"); time.sleep(0.5); shot("15-user-updated")
    st = page.evaluate("fetch('/api/whoami', {headers: {Authorization: 'Basic ' + btoa('ui-user:pw')}}).then(r => r.status)")
    assert st == 200, f"password lost after update: {st}"
    page.click("button[data-action=delete]"); page.click("dialog button[value=ok]"); page.wait_for_url("**/admin/users")
    go("admin/vhosts", "16-vhosts")
    page.click("text=Add a new virtual host"); page.fill("form[data-form=add] input[name=name]", "ui-vh")
    page.click("form[data-form=add] button:has-text('Add virtual host')"); page.wait_for_selector("a:has-text(\"ui-vh\")")
    go("admin/vhosts/ui-vh", "17-vhost")
    page.fill("form[data-form=limit] input[name=value]", "3"); page.click("form[data-form=limit] button.button"); time.sleep(0.5)
    page.click("button[data-action=delete]"); page.click("dialog button[value=ok]"); page.wait_for_url("**/admin/vhosts")
    go("admin/policies", "18-policies")
    page.click("text=Add / update a policy")
    uf = "#user-form-box form"
    page.fill(f"{uf} input[name=name]", "ui-pol"); page.fill(f"{uf} input[name=pattern]", "^ui\\.")
    page.select_option(f"{uf} select[name=apply_to]", "queues")
    page.click(f"{uf} button.link[data-arg=max-length]"); page.locator(f"{uf} .argrow .v").first.fill("50")
    page.click(f"{uf} button:has-text('Add / update policy')"); page.wait_for_selector("text=ui-pol"); shot("19-policy")
    page.click("#pol-list button[data-action=edit]"); shot("19b-policy-edit")
    # An operator policy caps the user policy's max-length.
    page.click("text=Add / update an operator policy")
    of = "#operator-form-box form"
    page.fill(f"{of} input[name=name]", "ui-oppol"); page.fill(f"{of} input[name=pattern]", "^ui\\.")
    page.click(f"{of} button.link[data-arg=max-length]"); page.locator(f"{of} .argrow .v").first.fill("20")
    page.click(f"{of} button:has-text('Add / update operator policy')"); page.wait_for_selector("#oppol-list >> text=ui-oppol"); shot("19c-operator-policy")
    go("queues/%2F/ui.test.q", "20-queue-with-policy")
    page.wait_for_selector("#q-props >> text=ui-oppol")
    eff = page.inner_text("#q-props")
    assert "max-length" in eff and "20" in eff, f"effective policy definition: {eff}"
    go("admin/policies", "x")
    page.click("#oppol-list button[data-action=delete]"); page.click("dialog button[value=ok]"); time.sleep(0.5)
    page.click("#pol-list button[data-action=delete]"); page.click("dialog button[value=ok]"); time.sleep(0.5)
    go("admin/limits", "21-limits")
    go("admin/feature-flags", "22-ff")
    go("admin/deprecated-features", "22b-deprecated")
    page.wait_for_selector("text=transient_nonexcl_queues")
    # Stream pages (rabbitmq_stream_management): the tab, and a stream's
    # publishers and consumers.
    go("stream-connections", "22c-stream-connections")
    page.wait_for_selector("#tabs >> text=Stream Connections")
    st = page.evaluate("""fetch('/api/queues/%2F/ui.test.stream', {method: 'PUT', headers: {Authorization: 'Basic ' + btoa('guest:guest'),
        'Content-Type': 'application/json'}, body: JSON.stringify({durable: true, arguments: {'x-queue-type': 'stream'}})}).then(r => r.status)""")
    assert st in (201, 204), f"declare stream: {st}"
    go("queues/%2F/ui.test.stream", "22d-stream")
    page.wait_for_selector("text=Stream publishers"); page.wait_for_selector("text=Segments")
    page.evaluate("fetch('/api/queues/%2F/ui.test.stream', {method: 'DELETE', headers: {Authorization: 'Basic ' + btoa('guest:guest')}})")
    go("admin/cluster", "23-cluster")
    go("admin/tracing", "23b-tracing")
    page.fill("form[data-form=add] input[name=name]", "ui-trace")
    page.select_option("form[data-form=add] select[name=format]", "json")
    page.click("form[data-form=add] button:has-text('Add trace')"); page.wait_for_selector("text=ui-trace")
    page.wait_for_selector("text=ui-trace.log"); shot("23c-trace-added")
    page.click("button[data-action=stop]"); page.wait_for_selector("text=No traces running")
    page.click("button[data-action=download]"); time.sleep(0.5)
    page.click("button[data-action=remove]"); page.click("dialog button[value=ok]"); page.wait_for_selector("text=No trace log files")
    # Shovels (rabbitmq_shovel_management): add, watch it run, restart, delete.
    go("admin/dynamic-shovels", "23d-shovels")
    sf = "form[data-form=add]"
    page.fill(f"{sf} input[name=name]", "ui-shovel")
    page.fill(f"{sf} input[name=src-name]", "ui.shovel.src"); page.fill(f"{sf} input[name=dest-name]", "ui.shovel.dst")
    page.check(f"{sf} input[name=fwd]")
    page.click(f"{sf} button:has-text('Add shovel')"); page.wait_for_selector("text=ui-shovel"); shot("23e-shovel-added")
    go("admin/shovels", "23f-shovel-status")
    page.wait_for_selector("text=running")
    page.click("button[data-action=restart]"); page.wait_for_selector("text=Shovel restarted")
    go("admin/dynamic-shovels", "x")
    page.click("button[data-action=remove]"); page.click("dialog button[value=ok]"); page.wait_for_selector("text=No dynamic shovels")
    for q in ("ui.shovel.src", "ui.shovel.dst"):
        page.evaluate(f"fetch('/api/queues/%2F/{q}', {{method: 'DELETE', headers: {{Authorization: 'Basic ' + btoa('guest:guest')}}}})")
    # Federation (rabbitmq_federation_management): add an upstream, federate
    # an exchange with a policy, watch the link run, restart it, clean up.
    go("admin/federation-upstreams", "23g-federation-upstreams")
    page.fill(f"{sf} input[name=name]", "ui-upstream")
    page.fill(f"{sf} input[name=exchange]", "ui.fed.up")
    page.click(f"{sf} button:has-text('Add upstream')"); page.wait_for_selector("text=ui-upstream"); shot("23h-upstream-added")
    auth = "headers: {Authorization: 'Basic ' + btoa('guest:guest'), 'Content-Type': 'application/json'}"
    page.evaluate(f"""fetch('/api/exchanges/%2F/ui.fed.x', {{method: 'PUT', {auth}, body: JSON.stringify({{type: 'fanout'}})}})
        .then(() => fetch('/api/policies/%2F/ui-fed', {{method: 'PUT', {auth}, body: JSON.stringify({{pattern: '^ui\\.fed\\.x$',
        'apply-to': 'exchanges', definition: {{'federation-upstream': 'ui-upstream'}}}})}}))""")
    go("admin/federation", "23i-federation-status")
    page.wait_for_selector("text=running")
    page.click("button[data-action=restart]"); page.wait_for_selector("text=Link restarted")
    page.evaluate(f"fetch('/api/policies/%2F/ui-fed', {{method: 'DELETE', {auth}}})")
    go("admin/federation-upstreams", "x")
    page.click("button[data-action=remove]"); page.click("dialog button[value=ok]"); page.wait_for_selector("text=No upstreams")
    for x in ("ui.fed.x", "ui.fed.up"):
        page.evaluate(f"fetch('/api/exchanges/%2F/{x}', {{method: 'DELETE', {auth}}})")
    # live refresh works without losing a form value
    page.select_option("#interval", "5000")
    go("queues", "24-queues-again")
    page.click("text=Add a new queue"); page.fill("form[data-form=add] input[name=name]", "typing")
    time.sleep(6.5)
    assert page.input_value("form[data-form=add] input[name=name]") == "typing", "form reset by refresh"
    page.goto(base + "/#/queues/%2F/ui.test.q"); page.wait_for_selector("text=Delete queue")
    page.click("button[data-action=delete]"); page.click("dialog button[value=ok]"); page.wait_for_url("**/#/queues")
    go("nope", "25-404")
    page.click("#logout"); page.wait_for_selector("#login")
    b.close()
# expected HTTP errors: bad login (401 whoami)
errors = [e for e in errors if "whoami" not in e]
if errors:
    print("\n".join(errors))
    sys.exit(1)
print("management UI: all checks passed")
