using System.Diagnostics;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text;
using Microsoft.Data.Sqlite;
using RabbitMQ.Client;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Tests.Diagnostics;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.RabbitMq
{
    /// <summary>
    /// Real NumberingService process restart during an active live cross-post.
    /// Serialized with other live numbering tests because they share RabbitMQ topology.
    /// </summary>
    [Collection("NumberingLive")]
    public sealed class NumberingProcessRestartTests
    {
        /// <summary>Abrupt process kill after one of two cross-post memberships is confirmed.</summary>
        [NumberingLiveRabbitMqFact]
        public Task AbruptKill_DuringActiveCrossPost_CompletesExactlyOnce() =>
            RunCrossPostRestartAsync(graceful: false);

        /// <summary>Graceful process stop after one of two cross-post memberships is confirmed.</summary>
        [NumberingLiveRabbitMqFact]
        public Task GracefulStop_DuringActiveCrossPost_CompletesExactlyOnce() =>
            RunCrossPostRestartAsync(graceful: true);

        /// <summary>
        /// Starts a real NumberingService process, confirms one membership of a live cross-post,
        /// restarts the process, and verifies completion, replay, and number assignment.
        /// </summary>
        /// <param name="graceful"><see langword="true"/> to request a console Ctrl+Break stop; otherwise kill the process.</param>
        private static async Task RunCrossPostRestartAsync(bool graceful)
        {
            var endpoints = NumberingLiveEnvironment.TryGetEndpoints();
            Assert.NotNull(endpoints);
            Assert.True(await RedisReachableAsync(), "NumberingService process restart requires Redis at the shipped JSON endpoint.");

            var groupA = "vector.numbering.live." + Guid.NewGuid().ToString("N");
            var groupB = "vector.numbering.live." + Guid.NewGuid().ToString("N");
            await NumberingLiveMySql.DeleteLeftoverTestGroupsAsync(endpoints.ConnectionString);
            await NumberingRabbitMqIntegrationTests.PurgeNumberingInputAsync(endpoints);
            await PurgeQueueAsync(endpoints, NumberingTopology.CallbackQueue);
            await PurgeQueueAsync(endpoints, NumberingTopology.OverviewDbInputQueue);
            await NumberingLiveMySql.InsertGroupAsync(endpoints.ConnectionString, groupA);
            await NumberingLiveMySql.InsertGroupAsync(endpoints.ConnectionString, groupB);

            var directory = NumberingTestSupport.CreateTempDirectory();
            var logDirectory = Path.Combine(directory, "logs");
            Directory.CreateDirectory(logDirectory);
            Process? process = null;
            NumberingProducerReplyQueue? replyQueue = null;
            try
            {
                process = await StartNumberingProcessAsync(directory, logDirectory, allocateConsole: graceful);
                replyQueue = await NumberingProducerReplyQueue.DeclareAsync(endpoints);
                var messageId = "<process-cross-" + Guid.NewGuid().ToString("N") + "@example.test>";
                var allocated = await PublishAndWaitAsync(endpoints, replyQueue, messageId, 1, groupA, groupB);
                Assert.Equal(NmrbStatus.Allocated, allocated.Status);
                Assert.Equal(2, allocated.Memberships.Count);

                var first = allocated.Memberships[0];
                var second = allocated.Memberships[1];
                await PublishCallbackAsync(endpoints, CreateCommitted(first, messageId, availableHigh: first.ArticleNumber));
                await WaitForArticleStateAsync(directory, confirmedCount: 1, completed: 0, membershipConfirmed: 1);

                await StopProcessAsync(process, graceful);
                process.Dispose();
                process = null;
                if (!graceful)
                {
                    await Task.Delay(TimeSpan.FromSeconds(6));
                }

                process = await StartNumberingProcessAsync(directory, logDirectory, allocateConsole: graceful);

                await WaitForArticleStateAsync(directory, confirmedCount: 1, completed: 0, membershipConfirmed: 1);
                await PublishCallbackAsync(endpoints, CreateCommitted(first, messageId, availableHigh: first.ArticleNumber));
                await WaitForArticleStateAsync(directory, confirmedCount: 1, completed: 0, membershipConfirmed: 1);

                await PublishCallbackAsync(endpoints, CreateCommitted(second, messageId, availableHigh: second.ArticleNumber));
                await WaitForArticleStateAsync(directory, confirmedCount: 2, completed: 1, membershipConfirmed: 2);
                await PublishCallbackAsync(endpoints, CreateCommitted(first, messageId, availableHigh: first.ArticleNumber));
                await PublishCallbackAsync(endpoints, CreateCommitted(second, messageId, availableHigh: second.ArticleNumber));
                await WaitForArticleStateAsync(directory, confirmedCount: 2, completed: 1, membershipConfirmed: 2);

                var replay = await PublishAndWaitAsync(endpoints, replyQueue, messageId, 1, groupA, groupB);
                Assert.Equal(NmrbStatus.DuplicateReplay, replay.Status);
                Assert.Equal(first.ArticleNumber, replay.Memberships[0].ArticleNumber);
                Assert.Equal(second.ArticleNumber, replay.Memberships[1].ArticleNumber);

                var nextMessageId = "<process-cross-next-" + Guid.NewGuid().ToString("N") + "@example.test>";
                var next = await PublishAndWaitAsync(
                    endpoints,
                    replyQueue,
                    nextMessageId,
                    2,
                    groupA,
                    groupB);
                Assert.Equal(NmrbStatus.Allocated, next.Status);
                Assert.True(next.Memberships[0].ArticleNumber > first.ArticleNumber);
                Assert.True(next.Memberships[1].ArticleNumber > second.ArticleNumber);
                Assert.Equal(1, ReadIncompleteCount(directory));
                await PublishCallbackAsync(endpoints, CreateCommitted(next.Memberships[0], nextMessageId, next.Memberships[0].ArticleNumber));
                await PublishCallbackAsync(endpoints, CreateCommitted(next.Memberships[1], nextMessageId, next.Memberships[1].ArticleNumber));
                await WaitForCompletedArticlesAsync(directory, completedArticles: 2, membershipConfirmed: 4);
                Assert.Equal(0, ReadIncompleteCount(directory));
            }
            finally
            {
                if (process is not null)
                {
                    try
                    {
                        await StopProcessAsync(process, graceful: false);
                    }
                    catch (InvalidOperationException)
                    {
                    }

                    process.Dispose();
                }

                if (replyQueue is not null)
                {
                    await replyQueue.DisposeAsync();
                }

                await NumberingLiveMySql.DeleteTestGroupAsync(endpoints.ConnectionString, groupA);
                await NumberingLiveMySql.DeleteTestGroupAsync(endpoints.ConnectionString, groupB);
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>Starts VectorNNTPD.NumberingService.exe against an isolated data directory and waits until it accepts work.</summary>
        /// <param name="directory">Isolated numbering data directory.</param>
        /// <param name="logDirectory">Isolated log directory.</param>
        /// <param name="allocateConsole"><see langword="true"/> to allocate a console so a graceful close request can be delivered.</param>
        /// <returns>The running process. The caller owns stop and dispose.</returns>
        private static async Task<Process> StartNumberingProcessAsync(string directory, string logDirectory, bool allocateConsole)
        {
            var exe = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.NumberingService.exe");
            Assert.True(File.Exists(exe), "NumberingService executable was not copied to the test output directory.");
            var output = new StringBuilder();
            Process process;
            if (allocateConsole)
            {
                process = StartIsolatedConsoleProcess(exe, directory, logDirectory);
            }
            else
            {
                var start = new ProcessStartInfo
                {
                    FileName = exe,
                    Arguments = "--console",
                    WorkingDirectory = AppContext.BaseDirectory,
                    UseShellExecute = false,
                    RedirectStandardOutput = true,
                    RedirectStandardError = true,
                    CreateNoWindow = true,
                };
                ApplyProcessEnvironment(start.Environment, directory, logDirectory);
                process = new Process { StartInfo = start, EnableRaisingEvents = true };
                process.OutputDataReceived += (_, args) =>
                {
                    if (args.Data is not null)
                    {
                        lock (output)
                        {
                            output.AppendLine(args.Data);
                        }
                    }
                };
                process.ErrorDataReceived += (_, args) =>
                {
                    if (args.Data is not null)
                    {
                        lock (output)
                        {
                            output.AppendLine(args.Data);
                        }
                    }
                };
                Assert.True(process.Start());
                process.BeginOutputReadLine();
                process.BeginErrorReadLine();
            }

            var started = DateTime.UtcNow;
            var deadline = started + TimeSpan.FromSeconds(45);
            while (DateTime.UtcNow < deadline)
            {
                if (process.HasExited)
                {
                    var exitCode = process.ExitCode;
                    process.Dispose();
                    throw new InvalidOperationException(
                        "NumberingService process exited during startup with code " + exitCode + ". " + Snapshot(output) + ReadLogs(logDirectory));
                }

                if (LogContainsAfter(logDirectory, started, "Numbering runtime started"))
                {
                    return process;
                }

                await Task.Delay(100);
            }

            await StopProcessAsync(process, graceful: false);
            process.Dispose();
            throw new TimeoutException("NumberingService process did not become ready. " + Snapshot(output) + ReadLogs(logDirectory));
        }

        /// <summary>Stops the numbering process gracefully or abruptly and waits for exit.</summary>
        /// <param name="process">Running numbering process.</param>
        /// <param name="graceful"><see langword="true"/> to request Ctrl+Break before falling back to kill.</param>
        private static async Task StopProcessAsync(Process process, bool graceful)
        {
            if (HasExited(process))
            {
                return;
            }

            if (graceful)
            {
                TryRequestGracefulStop(process);
                var exited = await WaitForExitAsync(process, TimeSpan.FromSeconds(30));
                if (exited)
                {
                    return;
                }

                Assert.Fail("NumberingService process did not exit after a graceful stop request.");
            }

            try
            {
                process.Kill(entireProcessTree: true);
            }
            catch (InvalidOperationException)
            {
            }

            await WaitForExitAsync(process, TimeSpan.FromSeconds(15));
            Assert.True(HasExited(process), "NumberingService process did not exit.");
        }

        /// <summary>Publishes one NMIB cross-post and waits for the matching NMRB record.</summary>
        private static async Task<NmrbRecord> PublishAndWaitAsync(
            NumberingLiveEndpoints endpoints,
            NumberingProducerReplyQueue replyQueue,
            string messageId,
            ulong producerSeq,
            params string[] groups)
        {
            var factory = CreateFactory(endpoints);
            await using var connection = await factory.CreateConnectionAsync();
            await using var channel = await connection.CreateChannelAsync();
            var body = NumberingTestSupport.EncodeNmib(replyQueue.ReplyKey, messageId, producerSeq, groups);
            var properties = new BasicProperties { DeliveryMode = DeliveryModes.Persistent, Persistent = true };
            await channel.BasicPublishAsync(NumberingTopology.Exchange, NumberingTopology.InputQueue, false, properties, body);

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
            while (DateTime.UtcNow < deadline)
            {
                var result = await replyQueue.Channel.BasicGetAsync(replyQueue.ReplyKey, autoAck: true);
                if (result is not null)
                {
                    Assert.True(NmrbCodec.TryDecode(result.Body, 2_097_152, out var batch, out var error), error);
                    Assert.NotNull(batch);
                    var match = batch.Records.FirstOrDefault(record => record.ProducerSeq == producerSeq);
                    if (match is not null)
                    {
                        return match;
                    }
                }

                await Task.Delay(20);
            }

            throw new TimeoutException("NMRB result was not received from the NumberingService process.");
        }

        /// <summary>Publishes one committed NMCB callback to the live callback queue.</summary>
        private static async Task PublishCallbackAsync(NumberingLiveEndpoints endpoints, NmcbFrame callback)
        {
            var factory = CreateFactory(endpoints);
            await using var connection = await factory.CreateConnectionAsync();
            await using var channel = await connection.CreateChannelAsync();
            var properties = new BasicProperties { DeliveryMode = DeliveryModes.Persistent, Persistent = true };
            await channel.BasicPublishAsync(
                NumberingTopology.Exchange,
                NumberingTopology.CallbackQueue,
                false,
                properties,
                NmcbCodec.Encode(callback));
        }

        /// <summary>Waits until durable membership confirmation and article remainder match the expected state.</summary>
        private static async Task WaitForArticleStateAsync(string directory, int confirmedCount, int completed, int membershipConfirmed)
        {
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(20);
            while (DateTime.UtcNow < deadline)
            {
                if (TryReadArticleState(directory, out var actualConfirmed, out var actualCompleted, out var actualMemberships)
                    && actualConfirmed == confirmedCount
                    && actualCompleted == completed
                    && actualMemberships == membershipConfirmed)
                {
                    return;
                }

                await Task.Delay(50);
            }

            TryReadArticleState(directory, out var confirmed, out var done, out var memberships);
            Assert.Fail(
                $"Durable cross-post state was confirmed_count={confirmed}, completed={done}, confirmed_memberships={memberships}; " +
                $"expected confirmed_count={confirmedCount}, completed={completed}, confirmed_memberships={membershipConfirmed}.");
        }

        /// <summary>Reads durable article remainder and confirmed membership counts from <c>membership.sqlite</c>.</summary>
        private static bool TryReadArticleState(string directory, out long confirmedCount, out long completed, out long membershipConfirmed)
        {
            confirmedCount = 0;
            completed = 0;
            membershipConfirmed = 0;
            var path = Path.Combine(directory, MembershipIndex.DatabaseFileName);
            if (!File.Exists(path))
            {
                return false;
            }

            try
            {
                using var connection = OpenReadOnly(path);
                using (var article = connection.CreateCommand())
                {
                    article.CommandText = "SELECT confirmed_count, completed FROM article_operations;";
                    using var reader = article.ExecuteReader();
                    if (!reader.Read())
                    {
                        return false;
                    }

                    confirmedCount = reader.GetInt64(0);
                    completed = reader.GetInt64(1);
                }

                using (var memberships = connection.CreateCommand())
                {
                    memberships.CommandText = "SELECT COUNT(*) FROM memberships WHERE allocation_state = $confirmed;";
                    memberships.Parameters.AddWithValue("$confirmed", (int)AllocationState.Confirmed);
                    membershipConfirmed = (long)(memberships.ExecuteScalar() ?? 0L);
                }

                return true;
            }
            catch (SqliteException)
            {
                return false;
            }
        }

        /// <summary>Waits until the expected number of durable article operations are complete.</summary>
        private static async Task WaitForCompletedArticlesAsync(string directory, int completedArticles, int membershipConfirmed)
        {
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(20);
            while (DateTime.UtcNow < deadline)
            {
                if (TryReadCompletionCounts(directory, out var completed, out var memberships)
                    && completed == completedArticles
                    && memberships == membershipConfirmed)
                {
                    return;
                }

                await Task.Delay(50);
            }

            TryReadCompletionCounts(directory, out var actualCompleted, out var actualMemberships);
            Assert.Fail(
                $"Durable completion state was completed_articles={actualCompleted}, confirmed_memberships={actualMemberships}; " +
                $"expected completed_articles={completedArticles}, confirmed_memberships={membershipConfirmed}.");
        }

        /// <summary>Reads completed article-operation and confirmed membership counts.</summary>
        private static bool TryReadCompletionCounts(string directory, out long completedArticles, out long membershipConfirmed)
        {
            completedArticles = 0;
            membershipConfirmed = 0;
            var path = Path.Combine(directory, MembershipIndex.DatabaseFileName);
            if (!File.Exists(path))
            {
                return false;
            }

            try
            {
                using var connection = OpenReadOnly(path);
                using (var article = connection.CreateCommand())
                {
                    article.CommandText = "SELECT COUNT(*) FROM article_operations WHERE completed = 1;";
                    completedArticles = (long)(article.ExecuteScalar() ?? 0L);
                }

                using (var memberships = connection.CreateCommand())
                {
                    memberships.CommandText = "SELECT COUNT(*) FROM memberships WHERE allocation_state = $confirmed;";
                    memberships.Parameters.AddWithValue("$confirmed", (int)AllocationState.Confirmed);
                    membershipConfirmed = (long)(memberships.ExecuteScalar() ?? 0L);
                }

                return true;
            }
            catch (SqliteException)
            {
                return false;
            }
        }

        /// <summary>Counts incomplete durable article operations.</summary>
        private static long ReadIncompleteCount(string directory)
        {
            using var connection = OpenReadOnly(Path.Combine(directory, MembershipIndex.DatabaseFileName));
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT COUNT(*) FROM article_operations WHERE completed = 0;";
            return (long)(command.ExecuteScalar() ?? 0L);
        }

        /// <summary>Opens a read-only SQLite connection against the isolated membership database.</summary>
        private static SqliteConnection OpenReadOnly(string path)
        {
            SQLitePCL.Batteries_V2.Init();
            var connection = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = path,
                Mode = SqliteOpenMode.ReadOnly,
                Pooling = false,
            }.ConnectionString);
            connection.Open();
            using var timeout = connection.CreateCommand();
            timeout.CommandText = "PRAGMA busy_timeout=5000;";
            timeout.ExecuteNonQuery();
            return connection;
        }

        /// <summary>Builds a committed callback for one NMRB membership.</summary>
        private static NmcbFrame CreateCommitted(NmrbMembership membership, string messageId, ulong availableHigh)
        {
            var group = Encoding.UTF8.GetString(membership.GroupOctets);
            var frame = NumberingThroughputMetricsTests.CreateCommitted(
                new AllocationRecord
                {
                    ArticleNumber = membership.ArticleNumber,
                    AllocationGeneration = membership.AllocationGeneration,
                    OwnerGeneration = membership.OwnerGeneration,
                    ProducerId = 1,
                    ProducerSeq = 1,
                    AllocatedUnixMs = 0,
                    State = AllocationState.Allocated,
                    GroupOctets = membership.GroupOctets,
                    MessageIdOctets = Encoding.ASCII.GetBytes(messageId),
                    Identity = new byte[NumberingLimits.IdentityLength],
                    GroupHash = new byte[NumberingLimits.HashLength],
                    MessageIdHash = new byte[NumberingLimits.HashLength],
                    OverviewPayload = [],
                },
                messageId,
                group);
            return new NmcbFrame
            {
                EventKind = frame.EventKind,
                Flags = frame.Flags,
                AvailabilityVersion = availableHigh,
                OwnerGeneration = membership.OwnerGeneration,
                AllocationGeneration = membership.AllocationGeneration,
                ArticleNumber = membership.ArticleNumber,
                PreviousAllocationGeneration = 0,
                StoredGeneration = 0,
                AvailableHigh = availableHigh,
                GroupHash = frame.GroupHash,
                MessageIdHash = frame.MessageIdHash,
                PreviousMessageIdHash = frame.PreviousMessageIdHash,
                StoredMessageIdHash = frame.StoredMessageIdHash,
                GroupOctets = membership.GroupOctets,
                MessageIdOctets = frame.MessageIdOctets,
                PreviousMessageIdOctets = frame.PreviousMessageIdOctets,
                StoredMessageIdOctets = frame.StoredMessageIdOctets,
            };
        }

        /// <summary>Purges one numbering queue when it already exists.</summary>
        private static async Task PurgeQueueAsync(NumberingLiveEndpoints endpoints, string queue)
        {
            var factory = CreateFactory(endpoints);
            await using var connection = await factory.CreateConnectionAsync();
            await using var channel = await connection.CreateChannelAsync();
            try
            {
                await channel.QueuePurgeAsync(queue);
            }
            catch (RabbitMQ.Client.Exceptions.OperationInterruptedException)
            {
            }
        }

        /// <summary>Creates a RabbitMQ connection factory from live endpoints. Password is not logged.</summary>
        private static ConnectionFactory CreateFactory(NumberingLiveEndpoints endpoints) =>
            new()
            {
                HostName = endpoints.RabbitHost,
                Port = endpoints.RabbitPort,
                UserName = endpoints.Username,
                Password = endpoints.Password,
                VirtualHost = endpoints.VirtualHost,
            };

        /// <summary>Returns whether the shipped Redis heartbeat endpoint accepts TCP.</summary>
        private static async Task<bool> RedisReachableAsync()
        {
            try
            {
                using var client = new TcpClient();
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                await client.ConnectAsync("198.18.0.70", 6379, timeout.Token);
                return client.Connected;
            }
            catch (Exception ex) when (ex is SocketException or OperationCanceledException or IOException)
            {
                return false;
            }
        }

        /// <summary>Waits until the process exits or the timeout elapses.</summary>
        private static async Task<bool> WaitForExitAsync(Process process, TimeSpan timeout)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (DateTime.UtcNow < deadline)
            {
                if (process.HasExited)
                {
                    return true;
                }

                await Task.Delay(50);
            }

            return HasExited(process);
        }

        /// <summary>
        /// Requests a graceful Generic Host stop from an isolated helper so the test host does not receive Ctrl+C.
        /// </summary>
        /// <param name="process">Running numbering process that owns an isolated console.</param>
        private static void TryRequestGracefulStop(Process process)
        {
            if (!OperatingSystem.IsWindows())
            {
                return;
            }

            var scriptPath = Path.Combine(Path.GetTempPath(), "vectornntp-numbering-ctrlc-" + Guid.NewGuid().ToString("N") + ".ps1");
            File.WriteAllText(
                scriptPath,
                """
                param([int]$ProcessId)
                Add-Type -TypeDefinition @"
                using System;
                using System.Runtime.InteropServices;
                public static class NumberingConsoleCtrl {
                  [DllImport("kernel32.dll", SetLastError=true)] public static extern bool FreeConsole();
                  [DllImport("kernel32.dll", SetLastError=true)] public static extern bool AttachConsole(uint dwProcessId);
                  [DllImport("kernel32.dll", SetLastError=true)] public static extern bool GenerateConsoleCtrlEvent(uint dwCtrlEvent, uint dwProcessGroupId);
                  [DllImport("kernel32.dll", SetLastError=true)] public static extern bool SetConsoleCtrlHandler(IntPtr handlerRoutine, bool add);
                }
                "@
                [NumberingConsoleCtrl]::SetConsoleCtrlHandler([IntPtr]::Zero, $true) | Out-Null
                [NumberingConsoleCtrl]::FreeConsole() | Out-Null
                if (-not [NumberingConsoleCtrl]::AttachConsole([uint32]$ProcessId)) { exit 2 }
                [NumberingConsoleCtrl]::SetConsoleCtrlHandler([IntPtr]::Zero, $true) | Out-Null
                $ok = [NumberingConsoleCtrl]::GenerateConsoleCtrlEvent(0, 0)
                Start-Sleep -Milliseconds 400
                [NumberingConsoleCtrl]::FreeConsole() | Out-Null
                if (-not $ok) { exit 3 }
                """);
            try
            {
                using var helper = Process.Start(new ProcessStartInfo
                {
                    FileName = "powershell.exe",
                    Arguments = "-NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"" + scriptPath + "\" -ProcessId " + process.Id.ToString(System.Globalization.CultureInfo.InvariantCulture),
                    UseShellExecute = false,
                    CreateNoWindow = true,
                });
                helper?.WaitForExit(10_000);
            }
            catch (Exception ex) when (ex is InvalidOperationException or System.ComponentModel.Win32Exception)
            {
            }
            finally
            {
                try
                {
                    File.Delete(scriptPath);
                }
                catch (IOException)
                {
                }
            }
        }

        /// <summary>Copies numbering process environment overrides onto a start-info environment block.</summary>
        /// <param name="environment">Child environment dictionary.</param>
        /// <param name="directory">Isolated numbering data directory.</param>
        /// <param name="logDirectory">Isolated log directory.</param>
        private static void ApplyProcessEnvironment(
            System.Collections.Generic.IDictionary<string, string?> environment,
            string directory,
            string logDirectory)
        {
            environment["Numbering__DataDirectory"] = directory;
            environment["Numbering__BloomFilterMemoryBytes"] = "8388608";
            environment["Numbering__IdentityRetention"] = "00:00:00";
            environment["Numbering__LeaseSeconds"] = "5";
            environment["Numbering__Logging__File__Enabled"] = "true";
            environment["Numbering__Logging__File__LogDir"] = logDirectory;
            environment["OverviewDbSimulator__DataDirectory"] = Path.Combine(directory, "simulator-unused");
        }

        /// <summary>
        /// Starts NumberingService with a new hidden console so Ctrl+C stays off the test-host console.
        /// </summary>
        /// <param name="exe">Absolute NumberingService executable path.</param>
        /// <param name="directory">Isolated numbering data directory.</param>
        /// <param name="logDirectory">Isolated log directory.</param>
        /// <returns>The started process.</returns>
        private static Process StartIsolatedConsoleProcess(string exe, string directory, string logDirectory)
        {
            Assert.True(OperatingSystem.IsWindows(), "Graceful NumberingService stop requires a Windows console.");
            var environment = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);
            foreach (System.Collections.DictionaryEntry entry in Environment.GetEnvironmentVariables())
            {
                environment[(string)entry.Key] = (string?)entry.Value;
            }

            ApplyProcessEnvironment(environment, directory, logDirectory);
            var block = new StringBuilder();
            foreach (var pair in environment.OrderBy(static item => item.Key, StringComparer.OrdinalIgnoreCase))
            {
                if (pair.Value is null)
                {
                    continue;
                }

                block.Append(pair.Key).Append('=').Append(pair.Value).Append('\0');
            }

            block.Append('\0');
            var environmentPtr = Marshal.StringToHGlobalUni(block.ToString());
            var startup = new STARTUPINFO
            {
                cb = Marshal.SizeOf<STARTUPINFO>(),
                dwFlags = 0x00000001,
                wShowWindow = 0,
            };
            try
            {
                var commandLine = new StringBuilder("\"" + exe + "\" --console");
                if (!CreateProcessW(
                    exe,
                    commandLine,
                    IntPtr.Zero,
                    IntPtr.Zero,
                    false,
                    0x00000010 | 0x00000200 | 0x00000400,
                    environmentPtr,
                    AppContext.BaseDirectory,
                    ref startup,
                    out var created))
                {
                    throw new InvalidOperationException("NumberingService process could not be started. Win32 error " + Marshal.GetLastWin32Error() + ".");
                }

                CloseHandle(created.hThread);
                CloseHandle(created.hProcess);
                return Process.GetProcessById(created.dwProcessId);
            }
            finally
            {
                Marshal.FreeHGlobal(environmentPtr);
            }
        }

        [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
        private static extern bool CreateProcessW(
            string lpApplicationName,
            StringBuilder lpCommandLine,
            IntPtr lpProcessAttributes,
            IntPtr lpThreadAttributes,
            bool bInheritHandles,
            uint dwCreationFlags,
            IntPtr lpEnvironment,
            string lpCurrentDirectory,
            ref STARTUPINFO lpStartupInfo,
            out PROCESS_INFORMATION lpProcessInformation);

        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern bool CloseHandle(IntPtr handle);

        /// <summary>Win32 STARTUPINFO used to start NumberingService on a hidden console.</summary>
        [StructLayout(LayoutKind.Sequential, CharSet = CharSet.Unicode)]
        private struct STARTUPINFO
        {
            /// <summary>Structure size in bytes.</summary>
            public int cb;

            /// <summary>Reserved.</summary>
            public string? lpReserved;

            /// <summary>Desktop name.</summary>
            public string? lpDesktop;

            /// <summary>Window title.</summary>
            public string? lpTitle;

            /// <summary>Window X origin.</summary>
            public int dwX;

            /// <summary>Window Y origin.</summary>
            public int dwY;

            /// <summary>Window width.</summary>
            public int dwXSize;

            /// <summary>Window height.</summary>
            public int dwYSize;

            /// <summary>Console buffer width.</summary>
            public int dwXCountChars;

            /// <summary>Console buffer height.</summary>
            public int dwYCountChars;

            /// <summary>Fill attribute.</summary>
            public int dwFillAttribute;

            /// <summary>Startup flags. 0x1 is STARTF_USESHOWWINDOW.</summary>
            public int dwFlags;

            /// <summary>Show-window command. 0 is SW_HIDE.</summary>
            public short wShowWindow;

            /// <summary>Reserved byte count.</summary>
            public short cbReserved2;

            /// <summary>Reserved bytes.</summary>
            public IntPtr lpReserved2;

            /// <summary>Standard input handle.</summary>
            public IntPtr hStdInput;

            /// <summary>Standard output handle.</summary>
            public IntPtr hStdOutput;

            /// <summary>Standard error handle.</summary>
            public IntPtr hStdError;
        }

        /// <summary>Win32 PROCESS_INFORMATION returned by CreateProcess.</summary>
        [StructLayout(LayoutKind.Sequential)]
        private struct PROCESS_INFORMATION
        {
            /// <summary>Process handle.</summary>
            public IntPtr hProcess;

            /// <summary>Primary thread handle.</summary>
            public IntPtr hThread;

            /// <summary>Process identifier.</summary>
            public int dwProcessId;

            /// <summary>Primary thread identifier.</summary>
            public int dwThreadId;
        }

        /// <summary>Returns whether the process has exited, treating a detached process as exited.</summary>
        private static bool HasExited(Process process)
        {
            try
            {
                return process.HasExited;
            }
            catch (InvalidOperationException)
            {
                return true;
            }
        }

        /// <summary>Returns whether a log line containing <paramref name="text"/> was written at or after <paramref name="started"/>.</summary>
        private static bool LogContainsAfter(string logDirectory, DateTime started, string text)
        {
            if (!Directory.Exists(logDirectory))
            {
                return false;
            }

            foreach (var file in Directory.GetFiles(logDirectory, "*.log"))
            {
                try
                {
                    using var stream = new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
                    using var reader = new StreamReader(stream);
                    while (reader.ReadLine() is { } line)
                    {
                        if (line.Contains(text, StringComparison.Ordinal)
                            && line.Length >= 23
                            && DateTime.TryParse(line.AsSpan(0, 23), out var timestamp)
                            && timestamp >= started.AddSeconds(-1))
                        {
                            return true;
                        }
                    }
                }
                catch (IOException)
                {
                }
            }

            return false;
        }

        /// <summary>Reads isolated process logs for a startup failure message.</summary>
        private static string ReadLogs(string logDirectory)
        {
            if (!Directory.Exists(logDirectory))
            {
                return string.Empty;
            }

            var builder = new StringBuilder();
            foreach (var file in Directory.GetFiles(logDirectory, "*.log"))
            {
                try
                {
                    using var stream = new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
                    using var reader = new StreamReader(stream);
                    builder.AppendLine(reader.ReadToEnd());
                }
                catch (IOException)
                {
                }
            }

            return builder.ToString();
        }

        /// <summary>Copies captured process output for a startup failure message.</summary>
        private static string Snapshot(StringBuilder output)
        {
            lock (output)
            {
                return output.ToString();
            }
        }
    }
}
