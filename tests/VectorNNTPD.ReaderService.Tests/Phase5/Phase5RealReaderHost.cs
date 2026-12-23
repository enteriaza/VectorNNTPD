using System.Net.Http.Headers;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.Networking.Certificates;
using VectorNNTPD.ReaderService.ArticleIngestion;
using VectorNNTPD.ReaderService.Configuration;
using VectorNNTPD.ReaderService.Networking.Listeners;
using VectorNNTPD.ReaderService.Networking.Proxy;
using VectorNNTPD.ReaderService.RabbitMq;
using VectorNNTPD.ReaderService.RabbitMq.ArticleWork;
using VectorNNTPD.ReaderService.RabbitMq.Management;
using VectorNNTPD.ReaderService.Session;
using VectorNNTPD.ReaderService.Session.Authentication;
using VectorNNTPD.ReaderService.Storage;
using VectorNNTPD.ReaderService.Tests.Fixtures;
using VectorNNTPD.ReaderService.Tests.RabbitMq;
using VectorNNTPD.ReaderService.Transit;
using VectorNNTPD.ReaderService.Transport.BackFillerNntp;

namespace VectorNNTPD.ReaderService.Tests.Phase5;

/// <summary>
/// Reader NNTP host wired with production Article Work RPC and BackFiller NNTP client/pool.
/// Storage lookups return the production silence string so ARTICLE always continues to Article Work
/// (equivalent to an empty Storage fleet registry — not a stub Success path).
/// </summary>
internal sealed class Phase5RealReaderHost : IAsyncDisposable
{
    public const string StorageSilence = "Storage article lookup timed out with no positive response.";
    public const string AuthUser = "reader";
    public const string AuthPass = "secret";

    private readonly List<IAsyncDisposable> _owned = [];
    private readonly List<IApplicationService> _started = [];
    private readonly HttpClient _managementHttp;
    private bool _disposed;

    private Phase5RealReaderHost(
        NntpPlainListenerService listener,
        ArticleWorkRpcService rpc,
        BackFillerNntpConnectionManager pool,
        NntpSessionCensus census,
        RabbitMqService rabbit,
        HttpClient managementHttp,
        string host,
        int port)
    {
        Listener = listener;
        Rpc = rpc;
        Pool = pool;
        Census = census;
        Host = host;
        Port = port;
        _managementHttp = managementHttp;
        _owned.Add(rabbit);
        _owned.Add(pool);
    }

    public NntpPlainListenerService Listener { get; }

    public ArticleWorkRpcService Rpc { get; }

    public BackFillerNntpConnectionManager Pool { get; }

    public NntpSessionCensus Census { get; }

    public string Host { get; }

    public int Port { get; }

    public static async Task<Phase5RealReaderHost> StartAsync(CancellationToken cancellationToken)
    {
        var username = Environment.GetEnvironmentVariable(RabbitMqOptions.UsernameEnvironmentVariable)
            ?? throw new InvalidOperationException("VECTOR__RABBITMQ__USERNAME is required.");
        var password = Environment.GetEnvironmentVariable(RabbitMqOptions.PasswordEnvironmentVariable)
            ?? throw new InvalidOperationException("VECTOR__RABBITMQ__PASSWORD is required.");

        var rabbitOptions = RabbitMqOptionsTests.CreateValid();
        rabbitOptions.Hosts = ["198.18.0.3"];
        rabbitOptions.Username = username;
        rabbitOptions.Password = password;
        rabbitOptions.Management = new RabbitMqManagementOptions
        {
            BaseUrl = "http://198.18.0.3:15672",
            RequestTimeoutSeconds = 5,
        };

        var nntpd = TestHostFactory.CreateValidOptions();
        nntpd.BindAddress = ["127.0.0.1"];
        nntpd.BindPort = TestHostFactory.GetFreeTcpPort();
        nntpd.BindPortTls = 0;
        nntpd.AllowCleartextAuth = true;
        // Long enough for the 120-minute 5k soak; MaxIdleTime is 86400.
        // Idle sessions that never see a command are still disconnected at this bound.
        nntpd.IdleTime = 14_400;
        nntpd.ApplicationName = "VectorNNTPD.ReaderService";
        nntpd.DnsSuffix = "usenet.ninja";
        nntpd.BackFillerNntp = new BackFillerNntpOptions();

        var connectionName = RabbitMqRuntimeOptions.GetDefaultConnectionName(
            nntpd.ApplicationName,
            "nntpd01.usenet.ninja");
        var rabbitFactory = new RabbitMqClientConnectionFactory(
            NullLogger<RabbitMqClientConnectionFactory>.Instance);
        var rabbit = new RabbitMqService(
            rabbitFactory,
            Options.Create(rabbitOptions),
            new DelegateRabbitMqConnectionNameProvider(() => connectionName),
            NullLogger<RabbitMqService>.Instance);

        var managementHttp = new HttpClient
        {
            Timeout = TimeSpan.FromSeconds(10),
        };
        var inventory = new RabbitMqManagementHttpClient(
            new Phase5ManagementHttpClientFactory(managementHttp),
            Options.Create(rabbitOptions));

        var rpc = new ArticleWorkRpcService(
            rabbit,
            Options.Create(nntpd),
            inventory,
            NullLogger<ArticleWorkRpcService>.Instance);

        var pool = new BackFillerNntpConnectionManager(
            NullLogger<BackFillerNntpConnectionManager>.Instance,
            nntpd.BackFillerNntp,
            TimeProvider.System)
        {
            ServerCertificateValidationCallback = static (_, _, _, _) => true,
        };
        var backFiller = new BackFillerNntpArticleClient(pool, NullLogger<BackFillerNntpArticleClient>.Instance);
        var storage = new SilenceStorageLookup();
        var census = new NntpSessionCensus();

        var listener = new NntpPlainListenerService(
            Options.Create(nntpd),
            new TrustedProxyHosts(Options.Create(nntpd)),
            new TlsCertificateContextProvider(NullLogger<TlsCertificateContextProvider>.Instance),
            new Phase5ReaderAuthProvider(),
            DisabledArticleIngestionQueue.Instance,
            TransitPeerAuthorization.Disabled,
            NullLoggerFactory.Instance,
            NullLogger<NntpPlainListenerService>.Instance,
            sessionCensus: census,
            articleWorkRpc: rpc,
            storageArticleLookup: storage,
            backFillerNntpArticleClient: backFiller);

        await rabbit.StartAsync(cancellationToken);
        await rpc.StartAsync(cancellationToken);
        await pool.StartAsync(cancellationToken);
        await listener.StartAsync(cancellationToken);

        var ep = listener.LocalEndPoints[0];
        var host = new Phase5RealReaderHost(
            listener,
            rpc,
            pool,
            census,
            rabbit,
            managementHttp,
            ep.Address.ToString(),
            ep.Port);
        host._started.AddRange([rabbit, rpc, pool, listener]);
        return host;
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        for (var i = _started.Count - 1; i >= 0; i--)
        {
            try
            {
                await _started[i].StopAsync(CancellationToken.None);
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort lab shutdown.
            }
        }

        _managementHttp.Dispose();
        foreach (var owned in _owned)
        {
            try
            {
                await owned.DisposeAsync();
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort.
            }
        }
    }

    private sealed class SilenceStorageLookup : IStorageArticleLookupClient
    {
        public Task<StorageArticleLookupResult> LookupAsync(ArticleId articleId, CancellationToken cancellationToken) =>
            Task.FromResult(StorageArticleLookupResult.NotFound(Guid.NewGuid(), articleId, StorageSilence));
    }

    private sealed class Phase5ReaderAuthProvider : INntpAuthenticationProvider
    {
        public ValueTask<NntpAuthenticationResult> AuthenticateAsync(
            string username,
            string password,
            CancellationToken cancellationToken = default)
        {
            if (username == AuthUser && password == AuthPass)
            {
                return ValueTask.FromResult(NntpAuthenticationResult.Success(
                    username,
                    new NntpAuthorization(
                        isAuthenticated: true,
                        authorizedReader: true,
                        authorizedTransit: false,
                        postingPermitted: false,
                        streamingPermitted: false)));
            }

            return ValueTask.FromResult(NntpAuthenticationResult.Failed);
        }
    }

    /// <summary>Returns the lab <see cref="HttpClient"/> for Management inventory calls.</summary>
    private sealed class Phase5ManagementHttpClientFactory(HttpClient client) : IHttpClientFactory
    {
        public HttpClient CreateClient(string name) => client;
    }
}
