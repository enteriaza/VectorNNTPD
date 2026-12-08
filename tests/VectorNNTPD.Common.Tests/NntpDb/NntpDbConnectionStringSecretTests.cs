using System.Globalization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MySqlConnector;
using Serilog.Events;
using Serilog.Formatting;
using Serilog.Formatting.Display;
using Serilog.Formatting.Json;
using Serilog.Parsing;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.Common.Tests.NntpDb
{
    /// <summary>
    /// Regresses BF-SEC-04: a malformed <c>ConnectionStrings:NntpDB</c> must not disclose supplied content through
    /// exception messages, exception rendering, options validation failures, or NntpDB log events.
    /// </summary>
    /// <remarks>
    /// Each case plants a distinctive fragment that MySqlConnector echoes in its own parser message. The raw parser
    /// exception is checked to contain the fragment first, so the absence assertions cannot pass vacuously.
    /// </remarks>
    public sealed class NntpDbConnectionStringSecretTests
    {
        /// <summary>Text-sink template matching the production console, file, and syslog layouts.</summary>
        private const string TextTemplate = "{Timestamp:yyyy-MM-dd HH:mm:ss.fff} [{Level:u3}] {Message:lj}{NewLine}{Exception}";

        /// <summary>
        /// Malformed strings with the fragment MySqlConnector echoes and the parser exception type it throws.
        /// The first is the <c>Password=ab;cd=ef</c> shape from the finding: the password's own delimiter turns its tail into an unknown key.
        /// </summary>
        /// <returns>Connection string, echoed fragment, and expected parser exception type.</returns>
        public static TheoryData<string, string, Type> MalformedStrings() => new()
        {
            { "Server=db;User ID=u;Password=ab;cd=ef", "'cd'", typeof(ArgumentException) },
            { "Server=db;User ID=u;Password=pw;Q7SECRETKEY=ef", "q7secretkey", typeof(ArgumentException) },
            { "Server=db;User ID=u;Password=pw;Port=Q7SECRETPORT", "Q7SECRETPORT", typeof(ArgumentException) },
            { "Server=db;User ID=u;Password=pw;SslMode=Q7SECRETMODE", "Q7SECRETMODE", typeof(ArgumentException) },
            { "Server=db;User ID=u;Password=pw;Pooling=Q7SECRETBOOL", "Q7SECRETBOOL", typeof(ArgumentException) },
        };

        /// <summary>Raw MySqlConnector parser output contains the planted fragment, proving the leak exists without sanitizing.</summary>
        /// <param name="connectionString">Malformed string.</param>
        /// <param name="fragment">Fragment the parser echoes.</param>
        /// <param name="parserType">Expected parser exception type.</param>
        [Theory]
        [MemberData(nameof(MalformedStrings))]
        public void Raw_parser_exception_echoes_supplied_content(string connectionString, string fragment, Type parserType)
        {
            var raw = Assert.ThrowsAny<Exception>(() => new MySqlConnectionStringBuilder(connectionString));

            Assert.IsType(parserType, raw);
            Assert.Contains(fragment, raw.ToString(), StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>
        /// Parse failures throw the fixed message, keep the parser exception as the inner exception, and render no fragment
        /// through <see cref="Exception.ToString"/> or <see cref="Exception.GetBaseException"/>.
        /// </summary>
        /// <param name="connectionString">Malformed string.</param>
        /// <param name="fragment">Fragment the parser echoes.</param>
        /// <param name="parserType">Expected parser exception type.</param>
        [Theory]
        [MemberData(nameof(MalformedStrings))]
        public void Parse_throws_fixed_message_and_retains_parser_type(string connectionString, string fragment, Type parserType)
        {
            var ex = Assert.Throws<NntpDbConfigurationException>(() => NntpDbConnectionString.Parse(connectionString));

            Assert.Equal("NntpDB connection string is malformed.", ex.Message);
            Assert.Equal(NntpDbConfigurationException.MalformedMessage, ex.Message);
            Assert.IsType(parserType, ex.InnerException);
            Assert.Equal(parserType.FullName, ex.ParserExceptionType);
            Assert.Same(ex, ex.GetBaseException());

            var rendered = ex.ToString();
            Assert.Contains(NntpDbConfigurationException.MalformedMessage, rendered, StringComparison.Ordinal);
            Assert.Contains(parserType.FullName!, rendered, StringComparison.Ordinal);
            Assert.Contains("(message withheld)", rendered, StringComparison.Ordinal);
            AssertNoLeak(rendered, fragment, connectionString);
            AssertNoLeak(ex.Message, fragment, connectionString);
        }

        /// <summary><see cref="NntpDbConnectionString.Validate"/> uses the same sanitized failure.</summary>
        /// <param name="connectionString">Malformed string.</param>
        /// <param name="fragment">Fragment the parser echoes.</param>
        /// <param name="parserType">Expected parser exception type.</param>
        [Theory]
        [MemberData(nameof(MalformedStrings))]
        public void Validate_throws_fixed_message(string connectionString, string fragment, Type parserType)
        {
            var ex = Assert.Throws<NntpDbConfigurationException>(() => NntpDbConnectionString.Validate(connectionString));

            Assert.Equal(NntpDbConfigurationException.MalformedMessage, ex.Message);
            Assert.IsType(parserType, ex.InnerException);
            AssertNoLeak(ex.ToString(), fragment, connectionString);
        }

        /// <summary>
        /// A conversion failure that MySqlConnector wraps (non-numeric <c>Port</c>) keeps both levels of the inner chain,
        /// and the rendering names both types without either message.
        /// </summary>
        [Fact]
        public void Nested_parser_chain_is_rendered_as_types_only()
        {
            const string connectionString = "Server=db;User ID=u;Password=pw;Port=Q7SECRETPORT";

            var ex = Assert.Throws<NntpDbConfigurationException>(() => NntpDbConnectionString.Parse(connectionString));

            var outer = Assert.IsType<ArgumentException>(ex.InnerException);
            Assert.IsType<FormatException>(outer.InnerException);
            var rendered = ex.ToString();
            Assert.Contains("System.ArgumentException (message withheld)", rendered, StringComparison.Ordinal);
            Assert.Contains("System.FormatException (message withheld)", rendered, StringComparison.Ordinal);
            AssertNoLeak(rendered, "Q7SECRETPORT", connectionString);
        }

        /// <summary>
        /// Wrapping the sanitized exception in the host's usual carriers keeps the fragment out of their messages and
        /// <see cref="Exception.ToString"/> rendering.
        /// </summary>
        [Fact]
        public void Wrapped_configuration_failure_does_not_leak_through_carriers()
        {
            const string connectionString = "Server=db;User ID=u;Password=pw;Q7SECRETKEY=ef";
            var ex = Assert.Throws<NntpDbConfigurationException>(() => NntpDbConnectionString.Parse(connectionString));

            Exception[] carriers =
            [
                new InvalidOperationException("Startup failed.", ex),
                new AggregateException(ex),
                new AggregateException(new InvalidOperationException("Startup failed.", ex)),
            ];

            foreach (var carrier in carriers)
            {
                AssertNoLeak(carrier.Message, "q7secretkey", connectionString);
                AssertNoLeak(carrier.ToString(), "q7secretkey", connectionString);
                Assert.Contains(NntpDbConfigurationException.MalformedMessage, carrier.ToString(), StringComparison.Ordinal);
            }
        }

        /// <summary>
        /// A faulted service execution task unwrapped as the lifecycle managers do
        /// (<see cref="AggregateException.GetBaseException"/>) yields an exception whose rendering has no fragment.
        /// </summary>
        [Fact]
        public async Task Faulted_execution_unwrapped_like_lifecycle_managers_does_not_leak()
        {
            const string connectionString = "Server=db;User ID=u;Password=pw;Q7SECRETKEY=ef";
            var ex = Assert.Throws<NntpDbConfigurationException>(() => NntpDbConnectionString.Parse(connectionString));

            Exception[] thrown = [ex, new InvalidOperationException("Provider account query failed.", ex)];
            foreach (var failure in thrown)
            {
                var execution = Task.FromException(failure);
                await Assert.ThrowsAnyAsync<Exception>(() => execution);

                var unwrapped = execution.Exception!.GetBaseException();

                Assert.Same(failure, unwrapped);
                AssertNoLeak(unwrapped.Message, "q7secretkey", connectionString);
                AssertNoLeak(unwrapped.ToString(), "q7secretkey", connectionString);
            }

            Assert.Same(ex, ex.GetBaseException());
        }

        /// <summary>The options validator reports only the fixed message for a malformed string.</summary>
        /// <param name="connectionString">Malformed string.</param>
        /// <param name="fragment">Fragment the parser echoes.</param>
        /// <param name="parserType">Unused; supplied by the shared data set.</param>
        [Theory]
        [MemberData(nameof(MalformedStrings))]
        public void Options_validator_reports_fixed_message_only(string connectionString, string fragment, Type parserType)
        {
            _ = parserType;
            var result = new NntpDbOptionsValidator().Validate(null, new NntpDbOptions { ConnectionString = connectionString });

            Assert.True(result.Failed);
            Assert.Contains(NntpDbConfigurationException.MalformedMessage, result.Failures!);
            foreach (var failure in result.Failures!)
            {
                AssertNoLeak(failure, fragment, connectionString);
            }

            var validation = new OptionsValidationException(
                Options.DefaultName,
                typeof(NntpDbOptions),
                result.Failures);
            AssertNoLeak(validation.Message, fragment, connectionString);
            AssertNoLeak(validation.ToString(), fragment, connectionString);
        }

        /// <summary>
        /// MySqlConnector parses during <c>OpenAsync</c>; the factory surfaces the same sanitized failure without contacting a server.
        /// </summary>
        /// <param name="connectionString">Malformed string.</param>
        /// <param name="fragment">Fragment the parser echoes.</param>
        /// <param name="parserType">Expected parser exception type.</param>
        [Theory]
        [MemberData(nameof(MalformedStrings))]
        public async Task Factory_open_throws_fixed_message(string connectionString, string fragment, Type parserType)
        {
            var ex = await Assert.ThrowsAsync<NntpDbConfigurationException>(
                () => new MySqlNntpDbConnectionFactory().OpenAsync(connectionString, TestContext.Current.CancellationToken));

            Assert.Equal(NntpDbConfigurationException.MalformedMessage, ex.Message);
            Assert.IsType(parserType, ex.InnerException);
            AssertNoLeak(ex.ToString(), fragment, connectionString);
        }

        /// <summary>
        /// <see cref="NntpDbService.StartAsync"/> fails closed, logs event 2206 with the fixed diagnostic and parser type only,
        /// and the formatted text and JSON output of every captured event contains no fragment.
        /// </summary>
        /// <param name="connectionString">Malformed string.</param>
        /// <param name="fragment">Fragment the parser echoes.</param>
        /// <param name="parserType">Expected parser exception type.</param>
        [Theory]
        [MemberData(nameof(MalformedStrings))]
        public async Task Service_start_logs_fixed_diagnostic_and_type_only(string connectionString, string fragment, Type parserType)
        {
            var logger = new SerilogFormattingLogger();
            var factory = new CountingFactory();
            var service = new NntpDbService(
                factory,
                Options.Create(new NntpDbOptions { ConnectionString = connectionString }),
                logger);

            var ex = await Assert.ThrowsAsync<NntpDbConfigurationException>(
                () => service.StartAsync(TestContext.Current.CancellationToken));

            Assert.Equal(NntpDbConfigurationException.MalformedMessage, ex.Message);
            Assert.False(service.IsAccepting);
            Assert.Equal(0, factory.OpenCount);

            var invalid = Assert.Single(logger.Entries, static entry => entry.EventId == 2206);
            Assert.Equal(LogLevel.Error, invalid.Level);
            Assert.Null(invalid.Exception);
            Assert.Contains(NntpDbConfigurationException.MalformedMessage, invalid.Text, StringComparison.Ordinal);
            Assert.Contains(parserType.FullName!, invalid.Text, StringComparison.Ordinal);
            Assert.Contains(parserType.FullName!, invalid.Json, StringComparison.Ordinal);

            foreach (var entry in logger.Entries)
            {
                AssertNoLeak(entry.Text, fragment, connectionString);
                AssertNoLeak(entry.Json, fragment, connectionString);
            }
        }

        /// <summary>
        /// The production renderers given the exception object directly (as the host fatal path does) render no fragment.
        /// </summary>
        [Fact]
        public void Serilog_text_and_json_rendering_of_the_exception_contain_no_fragment()
        {
            const string connectionString = "Server=db;User ID=u;Password=ab;cd=ef";
            var ex = Assert.Throws<NntpDbConfigurationException>(() => NntpDbConnectionString.Parse(connectionString));

            var (text, json) = SerilogFormattingLogger.Render(
                LogEventLevel.Fatal,
                "Host terminated unexpectedly",
                new InvalidOperationException("Startup failed.", ex));

            Assert.Contains(NntpDbConfigurationException.MalformedMessage, text, StringComparison.Ordinal);
            Assert.Contains(NntpDbConfigurationException.MalformedMessage, json, StringComparison.Ordinal);
            Assert.Contains("System.ArgumentException", text, StringComparison.Ordinal);
            AssertNoLeak(text, "'cd'", connectionString);
            AssertNoLeak(json, "'cd'", connectionString);
            Assert.DoesNotContain("not supported", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("not supported", json, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>A missing string keeps its own fixed message and has no parser exception.</summary>
        [Fact]
        public void Missing_string_keeps_configured_message()
        {
            var ex = Assert.Throws<NntpDbConfigurationException>(() => NntpDbConnectionString.Parse(" "));

            Assert.Equal("ConnectionStrings:NntpDB must be configured.", ex.Message);
            Assert.Null(ex.InnerException);
            Assert.Null(ex.ParserExceptionType);
        }

        /// <summary>A valid string parses exactly as MySqlConnector parses it.</summary>
        [Fact]
        public void Valid_string_parses_unchanged()
        {
            const string connectionString = "Server=db.example;Port=3307;Database=nntpdb;User ID=nntpd;Password=ab;Pooling=false;";

            var parsed = NntpDbConnectionString.Parse(connectionString);
            var expected = new MySqlConnectionStringBuilder(connectionString);

            Assert.Equal(expected.ConnectionString, parsed.ConnectionString);
            Assert.Equal("db.example", parsed.Server);
            Assert.Equal(3307u, parsed.Port);
            Assert.Equal("nntpdb", parsed.Database);
            Assert.False(parsed.Pooling);
            NntpDbConnectionString.Validate(connectionString);
            Assert.True(new NntpDbOptionsValidator().Validate(null, new NntpDbOptions { ConnectionString = connectionString }).Succeeded);
        }

        /// <summary>Asserts that <paramref name="text"/> contains neither the echoed fragment nor any password material.</summary>
        /// <param name="text">Rendered text under test.</param>
        /// <param name="fragment">Fragment the parser echoes.</param>
        /// <param name="connectionString">Supplied connection string.</param>
        private static void AssertNoLeak(string text, string fragment, string connectionString)
        {
            Assert.DoesNotContain(fragment, text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain(connectionString, text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("Password=", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("Q7SECRET", text, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>Factory that counts opens and fails the test if one is attempted.</summary>
        private sealed class CountingFactory : INntpDbConnectionFactory
        {
            /// <summary>Gets the number of open attempts.</summary>
            public int OpenCount { get; private set; }

            /// <inheritdoc />
            public Task<INntpDbSession> OpenAsync(string connectionString, CancellationToken cancellationToken)
            {
                OpenCount++;
                throw new InvalidOperationException("A malformed connection string must not reach open.");
            }
        }

        /// <summary>
        /// <see cref="ILogger{TCategoryName}"/> that converts each call to a Serilog <see cref="LogEvent"/> and renders it with
        /// the production text template and <see cref="JsonFormatter"/>, including the exception.
        /// </summary>
        private sealed class SerilogFormattingLogger : ILogger<NntpDbService>
        {
            /// <summary>Gets the rendered entries in call order.</summary>
            public List<Entry> Entries { get; } = [];

            /// <inheritdoc />
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            /// <inheritdoc />
            public bool IsEnabled(LogLevel logLevel) => true;

            /// <inheritdoc />
            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                var properties = new List<LogEventProperty>();
                var template = formatter(state, exception);
                if (state is IReadOnlyList<KeyValuePair<string, object?>> pairs)
                {
                    foreach (var (key, value) in pairs)
                    {
                        if (key == "{OriginalFormat}")
                        {
                            template = value as string ?? template;
                            continue;
                        }

                        properties.Add(new LogEventProperty(key, new ScalarValue(value)));
                    }
                }

                var (text, json) = Render(ToSerilogLevel(logLevel), template, exception, properties);
                Entries.Add(new Entry(eventId.Id, logLevel, exception, text, json));
            }

            /// <summary>Renders one event with the production text template and the JSON formatter.</summary>
            /// <param name="level">Serilog level.</param>
            /// <param name="template">Message template.</param>
            /// <param name="exception">Attached exception, if any.</param>
            /// <param name="properties">Template properties.</param>
            /// <returns>Text and JSON output.</returns>
            internal static (string Text, string Json) Render(
                LogEventLevel level,
                string template,
                Exception? exception,
                IEnumerable<LogEventProperty>? properties = null)
            {
                var logEvent = new LogEvent(
                    DateTimeOffset.UnixEpoch,
                    level,
                    exception,
                    new MessageTemplateParser().Parse(template),
                    properties ?? []);
                return (
                    Format(new MessageTemplateTextFormatter(TextTemplate, CultureInfo.InvariantCulture), logEvent),
                    Format(new JsonFormatter(renderMessage: true), logEvent));
            }

            /// <summary>Formats <paramref name="logEvent"/> with <paramref name="formatter"/>.</summary>
            /// <param name="formatter">Serilog formatter.</param>
            /// <param name="logEvent">Event to render.</param>
            /// <returns>Formatted output.</returns>
            private static string Format(ITextFormatter formatter, LogEvent logEvent)
            {
                using var writer = new StringWriter(CultureInfo.InvariantCulture);
                formatter.Format(logEvent, writer);
                return writer.ToString();
            }

            /// <summary>Maps a Microsoft level to the Serilog level.</summary>
            /// <param name="level">Microsoft level.</param>
            /// <returns>Serilog level.</returns>
            private static LogEventLevel ToSerilogLevel(LogLevel level) => level switch
            {
                LogLevel.Trace => LogEventLevel.Verbose,
                LogLevel.Debug => LogEventLevel.Debug,
                LogLevel.Information => LogEventLevel.Information,
                LogLevel.Warning => LogEventLevel.Warning,
                LogLevel.Error => LogEventLevel.Error,
                _ => LogEventLevel.Fatal,
            };

            /// <summary>One rendered log call.</summary>
            /// <param name="EventId">Event id.</param>
            /// <param name="Level">Microsoft level.</param>
            /// <param name="Exception">Exception passed to the logger.</param>
            /// <param name="Text">Production text-template output.</param>
            /// <param name="Json">JSON formatter output.</param>
            internal sealed record Entry(int EventId, LogLevel Level, Exception? Exception, string Text, string Json);
        }
    }
}
