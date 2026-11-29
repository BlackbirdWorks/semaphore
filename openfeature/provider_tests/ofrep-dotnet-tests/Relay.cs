using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;

namespace OfrepTests;

/// <summary>The relay under test: the real binary, a file store with flags.yaml served to Scenarios.ApiKey.</summary>
public sealed class Relay : IDisposable
{
    private static readonly TimeSpan ReadyTimeout = TimeSpan.FromSeconds(20);
    private static readonly TimeSpan StopTimeout = TimeSpan.FromSeconds(10);
    private const int StartAttempts = 3;

    private const int SigTerm = 15;

    [System.Runtime.InteropServices.DllImport("libc", EntryPoint = "kill", SetLastError = true)]
    private static extern int Kill(int pid, int signal);

    private readonly Process _process;
    private readonly string _work;
    private readonly StringBuilder _log = new();

    public string Url { get; }

    private Relay(Process process, string work, string url)
    {
        _process = process;
        _work = work;
        Url = url;
    }

    private string Log
    {
        get
        {
            lock (_log)
            {
                return _log.ToString();
            }
        }
    }

    private static string Binary()
    {
        var env = Environment.GetEnvironmentVariable("RELAY_BIN");
        return !string.IsNullOrEmpty(env) ? env : Path.GetFullPath(Path.Combine(Scenarios.Dir, "..", "..", "..", "out", "bin", "semaphore"));
    }

    /// <summary>Start on a free port; a relay that exited first (the port was taken after the probe) is started again.</summary>
    public static async Task<Relay> StartAsync(string flagsYaml)
    {
        InvalidOperationException? last = null;
        for (var attempt = 0; attempt < StartAttempts; attempt++)
        {
            try
            {
                return await StartOnceAsync(flagsYaml);
            }
            catch (RelayExitedException e)
            {
                last = e;
            }
        }

        throw last!;
    }

    private sealed class RelayExitedException(string message) : InvalidOperationException(message);

    private static int FreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static string Entry(string name, string kind, string key, string sum, int size) =>
        $"  - name: {name}\n    kind: {kind}\n    connection: control\n    key: {key}\n    format: yaml\n" +
        $"    checksum:\n      algorithm: sha256\n      value: \"{sum}\"\n    size: {size}\n";

    private static string Object(string store, string name, string kind, string content)
    {
        var data = Encoding.UTF8.GetBytes(content);
        var sum = Convert.ToHexString(SHA256.HashData(data)).ToLowerInvariant();
        var rel = $"objects/sha256/{sum[..2]}/{sum}.yaml";
        var target = Path.Combine(store, rel);
        Directory.CreateDirectory(Path.GetDirectoryName(target)!);
        File.WriteAllBytes(target, data);
        return Entry(name, kind, rel, sum, data.Length);
    }

    private static void WriteStore(string store, string flagsYaml)
    {
        var flagSets = "apiVersion: semaphore/v1\nkind: FlagSet\nflagSets:\n  - name: integration\n" +
                       $"    sources:\n      - integration-flags\n    apiKeys:\n      - {Scenarios.ApiKey}\n";
        var manifest = "apiVersion: semaphore/v1\nkind: Manifest\nchannel: stable\ngeneration: 1\nobjects:\n" +
                       Object(store, "flagsets", "flagSets", flagSets) +
                       Object(store, "integration-flags", "flags", flagsYaml);
        var target = Path.Combine(store, "manifests", "stable.yaml");
        Directory.CreateDirectory(Path.GetDirectoryName(target)!);
        File.WriteAllText(target, manifest);
    }

    private static async Task<Relay> StartOnceAsync(string flagsYaml)
    {
        var port = FreePort();
        var work = Directory.CreateTempSubdirectory("ofrep-relay-").FullName;
        var store = Path.Combine(work, "store");
        WriteStore(store, flagsYaml);
        var bootstrap = File.ReadAllText(Path.Combine(Scenarios.Dir, "..", "bootstrap.yaml"))
            .Replace("address: \":1031\"", $"address: \"127.0.0.1:{port}\"")
            .Replace("path: ./openfeature/provider_tests/store", $"path: {store}")
            .Replace("pollInterval: 1s", "pollInterval: 1h");
        var cfg = Path.Combine(work, "bootstrap.yaml");
        File.WriteAllText(cfg, bootstrap);

        var info = new ProcessStartInfo(Binary()) { RedirectStandardOutput = true, RedirectStandardError = true };
        info.ArgumentList.Add("--config");
        info.ArgumentList.Add(cfg);
        var process = Process.Start(info)!;
        var relay = new Relay(process, work, $"http://127.0.0.1:{port}");
        void Append(object _, DataReceivedEventArgs e)
        {
            lock (relay._log)
            {
                relay._log.AppendLine(e.Data);
            }
        }

        process.OutputDataReceived += Append;
        process.ErrorDataReceived += Append;
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();

        using var client = new HttpClient { Timeout = TimeSpan.FromSeconds(2) };
        var deadline = Stopwatch.StartNew();
        while (true)
        {
            if (process.HasExited)
            {
                Directory.Delete(work, true);
                throw new RelayExitedException($"relay exited ({process.ExitCode}): {relay.Log}");
            }

            // /readyz answers for this process only once it logged the address it listens on (another process may
            // hold the port this one failed to bind), and it is still running
            if (relay.Log.Contains($"\"address\":\"127.0.0.1:{port}\"") && await Ready(client, relay.Url) && !process.HasExited)
            {
                return relay;
            }

            if (deadline.Elapsed > ReadyTimeout)
            {
                process.Kill();
                await process.WaitForExitAsync();
                Directory.Delete(work, true);
                throw new TimeoutException($"relay at {relay.Url} not ready: {relay.Log}");
            }

            await Task.Delay(50);
        }
    }

    private static async Task<bool> Ready(HttpClient client, string url)
    {
        try
        {
            using var res = await client.GetAsync($"{url}/readyz");
            return res.StatusCode == HttpStatusCode.OK;
        }
        catch (HttpRequestException)
        {
            return false;
        }
        catch (TaskCanceledException)
        {
            // the request did not answer within the timeout of the client: the relay is not ready yet
            return false;
        }
    }

    /// <summary>SIGTERM, then a kill after the bound; a relay that had to be killed fails the suite.</summary>
    public void Dispose()
    {
        var killed = false;
        if (!_process.HasExited)
        {
            Kill(_process.Id, SigTerm);
            if (!_process.WaitForExit(StopTimeout))
            {
                _process.Kill();
                _process.WaitForExit();
                killed = true;
            }
        }

        // the output readers end with the process
        _process.WaitForExit();
        Directory.Delete(_work, true);
        if (killed)
        {
            throw new InvalidOperationException($"the relay at {Url} did not exit {StopTimeout.TotalSeconds} s after SIGTERM and was killed: {Log}");
        }
    }
}
