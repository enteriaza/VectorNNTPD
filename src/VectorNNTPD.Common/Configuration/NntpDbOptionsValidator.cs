using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.Common.Configuration
{
    /// <summary>Validates <see cref="NntpDbOptions"/> at bind / startup time.</summary>
    /// <remarks>
    /// Never includes the connection string, credentials, or MySqlConnector parser text in failure messages.
    /// A rejected string reports <see cref="NntpDbConfigurationException.MalformedMessage"/>.
    /// </remarks>
    internal sealed class NntpDbOptionsValidator : IValidateOptions<NntpDbOptions>
    {
        /// <inheritdoc />
        public ValidateOptionsResult Validate(string? name, NntpDbOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);

            var failures = new List<string>();
            if (string.IsNullOrWhiteSpace(options.ConnectionString))
            {
                failures.Add($"ConnectionStrings:{NntpDbOptions.ConnectionStringName} must be configured.");
            }
            else
            {
                try
                {
                    NntpDbConnectionString.Validate(options.ConnectionString);
                }
                catch (NntpDbConfigurationException ex)
                {
                    failures.Add(ex.Message);
                }
            }

            if (options.StartupTimeout <= TimeSpan.Zero)
            {
                failures.Add($"{nameof(NntpDbOptions.StartupTimeout)} must be greater than zero.");
            }

            return failures.Count > 0
                ? ValidateOptionsResult.Fail(failures)
                : ValidateOptionsResult.Success;
        }
    }
}
