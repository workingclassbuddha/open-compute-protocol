"""Foreground jobs executed by the browser that opens the OCP page."""


SHA256_WORKER_SCRIPT = """
      self.onmessage = async ({ data: file }) => {
        try {
          const hash = await crypto.subtle.digest("SHA-256", await file.arrayBuffer());
          const fingerprint = Array.from(new Uint8Array(hash), (byte) =>
            byte.toString(16).padStart(2, "0")).join("");
          self.postMessage({ fingerprint });
        } catch (error) {
          self.postMessage({ error: error.message || "Unable to read the file." });
        }
      };
""".strip()


# Shared by Jobs and /device. Only the isolated /device page accepts user files.
LOCAL_CHECKSUM_SCRIPT = """
    const checksumSupported = window.isSecureContext && typeof Worker === "function" && !!window.crypto?.subtle;
    const checksumHelp = "For local checksums, open OCP on localhost or over HTTPS in a current browser.";
    const checksumSample = new Blob(["OCP on-device proof"]);
    const expectedSampleHash = "b505aaa9957e02a98c8cf7b5c07448876ec48a9737fc8ebb6e3e2cfd20148c0d";
    function runLocalChecksum(file, finish) {
      let url, worker;
      function complete(message, fingerprint) {
        if (worker) worker.terminate();
        if (url) URL.revokeObjectURL(url);
        finish(message, fingerprint);
      }
      try {
        const workerScript = `{{SHA256_WORKER}}`;
        url = URL.createObjectURL(new Blob([workerScript], { type: "text/javascript" }));
        worker = new Worker(url);
        worker.onmessage = ({ data }) => {
          if (data.error) {
            complete(data.error);
          } else if (file === checksumSample && data.fingerprint !== expectedSampleHash) {
            complete("Sample failed: the SHA-256 checksum did not match.");
          } else {
            complete("Completed on this device.", data.fingerprint);
          }
        };
        worker.onerror = () => complete("This browser could not complete the local job.");
        worker.postMessage(file);
      } catch {
        complete("This browser could not start the local job.");
      }
    }
""".strip().replace("{{SHA256_WORKER}}", SHA256_WORKER_SCRIPT)


def render_device_jobs_page() -> str:
    return """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta http-equiv="Content-Security-Policy"
        content="default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; worker-src blob:; child-src blob:; form-action 'none'; base-uri 'none'">
  <meta name="theme-color" content="#071217">
  <title>Run on This Device · OCP</title>
  <style>
    :root { color-scheme: dark; font: 100%/1.55 system-ui, sans-serif; background: #071217; color: #ecf4f6; }
    main { box-sizing: border-box; max-width: 40rem; margin: 0 auto; padding: clamp(1.1rem, 5vw, 3rem); }
    a { color: #a9e4fb; }
    nav { display: flex; flex-wrap: wrap; gap: .75rem; }
    nav a { display: inline-flex; align-items: center; min-height: 44px; }
    h1 { font-size: clamp(2rem, 7vw, 3rem); line-height: 1.08; margin-bottom: .6rem; }
    h2 { margin: 0 0 .35rem; font-size: 1.25rem; }
    p { margin: 0 0 .9rem; color: #b4c7cc; }
    section { margin-top: 1.4rem; padding: 1.1rem; border: 1px solid #345058; border-radius: 1rem; background: #0d191e; }
    label { display: block; margin: .85rem 0 .3rem; font-weight: 600; }
    input { box-sizing: border-box; width: 100%; font: inherit; margin-bottom: .75rem; }
    .actions { display: flex; flex-wrap: wrap; gap: .55rem; }
    button { min-height: 44px; padding: .5rem .8rem; font: inherit; font-weight: 650; color: #071217;
             background: #68f2a7; border: 1px solid transparent; border-radius: .5rem; cursor: pointer; }
    button + button { background: transparent; border-color: #618487; color: #ecf4f6; }
    button:disabled { opacity: .45; cursor: default; }
    :focus-visible { outline: 2px solid #a9e4fb; outline-offset: 3px; }
    #result { margin: .8rem 0 0; }
    output { display: block; margin-top: .4rem; overflow-wrap: anywhere; font: 1rem/1.45 ui-monospace, monospace; }
    .status { margin-top: .85rem; margin-bottom: 0; }
  </style>
</head>
<body>
  <main>
    <nav aria-label="Job navigation">
      <a href="/app">← Jobs</a>
      <a href="/device/dispatch">Send or Receive a Job</a>
    </nav>
    <h1>Run on This Device</h1>
    <p>This job runs in your browser. Keep this page open until it finishes.</p>
    <section aria-labelledby="checksum-heading">
      <h2 id="checksum-heading">File checksum</h2>
      <p>Calculate a SHA-256 fingerprint for a file up to 64 MiB. The file and fingerprint stay on this device.</p>
      <label for="job-file">Select a file</label>
      <input type="file" id="job-file">
      <div class="actions">
        <button type="button" id="run" disabled>Calculate SHA-256</button>
        <button type="button" id="sample">Run Sample</button>
      </div>
      <p class="status" id="status" role="status"></p>
      <div id="result" hidden>
        <label for="digest">SHA-256 fingerprint</label>
        <output id="digest"></output>
      </div>
    </section>
  </main>
  <script>
    const fileInput = document.querySelector("#job-file");
    const run = document.querySelector("#run");
    const sample = document.querySelector("#sample");
    const status = document.querySelector("#status");
    const result = document.querySelector("#result");
    const digest = document.querySelector("#digest");
    {{LOCAL_CHECKSUM}}
    if (!checksumSupported) {
      sample.disabled = true;
      fileInput.disabled = true;
      status.textContent = checksumHelp;
    }

    let busy = false;
    fileInput.addEventListener("change", () => {
      run.disabled = !checksumSupported || busy || !fileInput.files.length;
      result.hidden = true;
      status.textContent = "";
    });

    function finish(message, fingerprint = "") {
      busy = false;
      fileInput.disabled = false;
      run.disabled = !fileInput.files.length;
      sample.disabled = false;
      status.textContent = message;
      digest.textContent = fingerprint;
      result.hidden = !fingerprint;
    }

    function calculate(file) {
      if (!file || !checksumSupported || busy) return;
      result.hidden = true;
      if (file.size > 64 * 1024 * 1024) {
        status.textContent = "Choose a file of 64 MiB or less.";
        return;
      }
      busy = true;
      fileInput.disabled = true;
      run.disabled = true;
      sample.disabled = true;
      status.textContent = "Calculating on this device…";

      runLocalChecksum(file, finish);
    }

    run.addEventListener("click", () => calculate(fileInput.files[0]));
    sample.addEventListener("click", () => calculate(checksumSample));
  </script>
</body>
</html>""".replace("{{LOCAL_CHECKSUM}}", LOCAL_CHECKSUM_SCRIPT)
