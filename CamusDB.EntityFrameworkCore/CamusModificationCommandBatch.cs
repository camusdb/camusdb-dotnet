using System.Data.Common;
using System.Diagnostics;
using System.Text;
using CamusDB.Client;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.EntityFrameworkCore.Update;

namespace CamusDB.EntityFrameworkCore;

/// <summary>
/// The rows that one <c>SaveChanges</c> writes, sent to the server as one batch.
///
/// <para><b>One exchange.</b> When the batch holds more than one row and the connection has a current
/// <see cref="CamusTransaction"/>, each row is its own statement, with its own parameters, in one
/// <see cref="CamusPipeline"/>, and the pipeline is sent once: over gRPC to a server that reads the
/// pipeline contract, the batch costs one round trip, not one per row. EF Core begins a transaction for
/// a <c>SaveChanges</c> that writes more than one row, so this is the usual case. Over REST, or to an
/// older server, the pipeline sends one statement at a time, with the same results.</para>
///
/// <para><b>One statement.</b> A batch of one row, and a batch with no current transaction
/// (<c>AutoTransactionBehavior.Never</c>, or an ambient transaction), sends each row as its own
/// command, as the provider did before it batched.</para>
///
/// <para><b>Logging and interception.</b> EF Core logs a batch as one command: its text is the text of
/// all its statements, and its parameters are the parameters of all of them, as for a batch of another
/// provider. A command interceptor sees that command. An interceptor that changes its text owns the
/// text: the batch then runs the command as written, as one statement.</para>
///
/// <para><b>Results.</b> Each statement keeps its own result. The values that a statement reads back
/// (<c>RETURNING</c>) go to the entity of that statement. A statement with a concurrency token that
/// writes no row throws <see cref="DbUpdateConcurrencyException"/> for its own entity. A statement that
/// fails throws <see cref="DbUpdateException"/> for its own entity, and the server rolls back the
/// transaction, so nothing that the batch wrote commits.</para>
/// </summary>
public sealed class CamusModificationCommandBatch : AffectedCountModificationCommandBatch
{
    /// <summary>The most rows one batch holds when the context does not set <c>MaxBatchSize</c>.</summary>
    public const int DefaultMaxBatchSize = 128;

    /// <summary>
    /// The most rows one batch can hold. One pipeline frame carries at most 256 operations, and the
    /// <c>BEGIN</c> of the transaction can travel in the frame too. A larger <c>MaxBatchSize</c> is
    /// read as this value.
    /// </summary>
    public const int MaxStatementsPerBatch = 255;

    /// <summary>
    /// The most bytes, as the batch estimates them, of the statements and parameter values of one
    /// batch. One pipeline frame carries at most 1 MiB; the estimate is not exact, so the batch keeps a
    /// margin. A row larger than this is a batch of its own.
    /// </summary>
    internal const int MaxBatchBytes = 768 * 1024;

    /// <summary>The bytes the batch adds for each parameter: its name, its type and the frame fields.</summary>
    private const int ParameterOverheadBytes = 24;

    private readonly List<StatementRange> statements = [];

    private int estimatedBytes;

    /// <summary>The text of each statement. Set by <see cref="Complete"/> when the batch holds more than
    /// one statement.</summary>
    private string[]? statementTexts;

    /// <summary>The rows that each statement wrote, when the batch ran as a pipeline.</summary>
    private int[]? affectedRows;

    /// <summary>The statement whose failure failed the pipeline, or -1 when the failure belongs to the
    /// whole batch.</summary>
    private int failedStatement = -1;

    public CamusModificationCommandBatch(ModificationCommandBatchFactoryDependencies dependencies)
        : this(dependencies, DefaultMaxBatchSize)
    {
    }

    public CamusModificationCommandBatch(ModificationCommandBatchFactoryDependencies dependencies, int maxBatchSize)
        : base(dependencies, Math.Clamp(maxBatchSize, 1, MaxStatementsPerBatch))
    {
    }

    /// <summary>Where one statement is in the batch: its text in <c>SqlBuilder</c>, its parameters in the
    /// command builder, and its estimated size.</summary>
    private readonly record struct StatementRange(int SqlStart, int SqlEnd, int ParameterStart, int ParameterEnd, int Bytes);

    protected override void AddCommand(IReadOnlyModificationCommand modificationCommand)
    {
        int sqlStart = SqlBuilder.Length;
        int parameterStart = RelationalCommandBuilder.Parameters.Count;

        base.AddCommand(modificationCommand);

        int sqlEnd = SqlBuilder.Length;
        int parameterEnd = RelationalCommandBuilder.Parameters.Count;
        int bytes = sqlEnd - sqlStart;
        for (int i = parameterStart; i < parameterEnd; i++)
        {
            IRelationalParameter parameter = RelationalCommandBuilder.Parameters[i];
            ParameterValues.TryGetValue(parameter.InvariantName, out object? value);
            bytes += ParameterOverheadBytes + parameter.InvariantName.Length + ValueBytes(value);
        }

        statements.Add(new StatementRange(sqlStart, sqlEnd, parameterStart, parameterEnd, bytes));
        estimatedBytes += bytes;
    }

    protected override void RollbackLastCommand(IReadOnlyModificationCommand modificationCommand)
    {
        estimatedBytes -= statements[^1].Bytes;
        statements.RemoveAt(statements.Count - 1);
        base.RollbackLastCommand(modificationCommand);
    }

    /// <summary>A batch is full when its estimated size passes <see cref="MaxBatchBytes"/>. The count
    /// limit is the maximum batch size, which the base class checks.</summary>
    protected override bool IsValid() => estimatedBytes <= MaxBatchBytes;

    /// <summary>
    /// The bytes a parameter value takes in a request, as an estimate: the UTF-8 length of a string, the
    /// length of a byte array, and a fixed size for the other values.
    /// </summary>
    private static int ValueBytes(object? value) => value switch
    {
        null or DBNull => 0,
        string text => Encoding.UTF8.GetByteCount(text),
        byte[] bytes => bytes.Length,
        Guid => 52,
        System.Collections.ICollection collection => 16 * collection.Count,
        _ => 16,
    };

    public override void Complete(bool moreBatchesExpected)
    {
        if (statements.Count > 1)
        {
            statementTexts = new string[statements.Count];
            for (int i = 0; i < statements.Count; i++)
            {
                StatementRange range = statements[i];
                statementTexts[i] = SqlBuilder.ToString(range.SqlStart, range.SqlEnd - range.SqlStart).TrimEnd();
            }
        }

        base.Complete(moreBatchesExpected);
    }

    public override void Execute(IRelationalConnection connection)
        => ExecuteCoreAsync(connection, async: false, CancellationToken.None).GetAwaiter().GetResult();

    public override Task ExecuteAsync(IRelationalConnection connection, CancellationToken cancellationToken = default)
        => ExecuteCoreAsync(connection, async: true, cancellationToken);

    private async Task ExecuteCoreAsync(IRelationalConnection connection, bool async, CancellationToken cancellationToken)
    {
        if (statementTexts is null)
        {
            await ExecuteOneStatementAsync(connection, async, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (connection.CurrentTransaction?.GetDbTransaction() is not CamusTransaction transaction)
        {
            await ExecuteEachStatementAsync(connection, async, cancellationToken).ConfigureAwait(false);
            return;
        }

        await ExecutePipelineAsync(connection, transaction, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Runs a batch of one statement as one EF Core command.</summary>
    private async Task ExecuteOneStatementAsync(IRelationalConnection connection, bool async, CancellationToken cancellationToken)
    {
        try
        {
            if (async)
                await base.ExecuteAsync(connection, cancellationToken).ConfigureAwait(false);
            else
                base.Execute(connection);
        }
        catch (DbUpdateException ex) when (ex is not DbUpdateConcurrencyException && SerializableRetryHelper.IsRetryable(ex.InnerException))
        {
            throw new DbUpdateConcurrencyException(ex.Message, ex.InnerException, AllEntries());
        }
    }

    /// <summary>
    /// Runs each statement as its own batch of one, for a batch with no current transaction: a pipeline
    /// needs one. Each statement commits on its own, as it did before the provider batched.
    /// </summary>
    private async Task ExecuteEachStatementAsync(IRelationalConnection connection, bool async, CancellationToken cancellationToken)
    {
        foreach (IReadOnlyModificationCommand modificationCommand in ModificationCommands)
        {
            CamusModificationCommandBatch single = new(Dependencies, maxBatchSize: 1);
            single.TryAddCommand(modificationCommand);
            single.Complete(moreBatchesExpected: false);
            await single.ExecuteCoreAsync(connection, async, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Runs the batch as one pipeline on <paramref name="transaction"/>. The logging and interception
    /// are those of <c>RelationalCommand.ExecuteReader</c>, for the one command that holds every
    /// statement of the batch; the send replaces the execution of that command.
    /// </summary>
    private async Task ExecutePipelineAsync(
        IRelationalConnection connection, CamusTransaction transaction, bool async, CancellationToken cancellationToken)
    {
        RawSqlCommand storeCommand = StoreCommand
            ?? throw new InvalidOperationException(RelationalStrings.ModificationCommandBatchNotComplete);
        IRelationalCommand relationalCommand = storeCommand.RelationalCommand;
        IRelationalCommandDiagnosticsLogger logger = Dependencies.Logger;
        DbContext context = Dependencies.CurrentContext.Context;

        DateTimeOffset startTime = DateTimeOffset.UtcNow;
        bool logExecute = logger.ShouldLogCommandExecute(startTime);
        Guid commandId = logger.ShouldLogCommandCreate(startTime) || logExecute ? Guid.NewGuid() : default;

        if (async)
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        else
            connection.Open();

        DbCommand command;
        try
        {
            command = relationalCommand.CreateDbCommand(
                new RelationalCommandParameterObject(
                    connection, storeCommand.ParameterValues, null, context, logger, CommandSource.SaveChanges),
                commandId,
                DbCommandMethod.ExecuteReader);
        }
        catch (Exception ex) when (ex is not DbUpdateException and not OperationCanceledException)
        {
            await CloseAsync(connection, async).ConfigureAwait(false);
            throw new DbUpdateException(RelationalStrings.UpdateStoreException, ex, AllEntries());
        }

        long started = Stopwatch.GetTimestamp();
        DbDataReader reader;
        try
        {
            if (logExecute)
            {
                InterceptionResult<DbDataReader> interception = async
                    ? await logger.CommandReaderExecutingAsync(connection, command, relationalCommand.LogCommandText, context, commandId,
                        connection.ConnectionId, startTime, CommandSource.SaveChanges, cancellationToken).ConfigureAwait(false)
                    : logger.CommandReaderExecuting(connection, command, relationalCommand.LogCommandText, context, commandId,
                        connection.ConnectionId, startTime, CommandSource.SaveChanges);

                reader = interception.HasResult
                    ? interception.Result
                    : await SendAsync(command, relationalCommand, transaction, async, cancellationToken).ConfigureAwait(false);

                reader = async
                    ? await logger.CommandReaderExecutedAsync(connection, command, relationalCommand.LogCommandText, context, commandId,
                        connection.ConnectionId, reader, startTime, Stopwatch.GetElapsedTime(started), CommandSource.SaveChanges,
                        cancellationToken).ConfigureAwait(false)
                    : logger.CommandReaderExecuted(connection, command, relationalCommand.LogCommandText, context, commandId,
                        connection.ConnectionId, reader, startTime, Stopwatch.GetElapsedTime(started), CommandSource.SaveChanges);
            }
            else
            {
                reader = await SendAsync(command, relationalCommand, transaction, async, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            TimeSpan duration = Stopwatch.GetElapsedTime(started);
            if (ex is OperationCanceledException || cancellationToken.IsCancellationRequested)
            {
                if (async)
                    await logger.CommandCanceledAsync(connection, command, relationalCommand.LogCommandText, context, DbCommandMethod.ExecuteReader,
                        commandId, connection.ConnectionId, startTime, duration, CommandSource.SaveChanges, cancellationToken).ConfigureAwait(false);
                else
                    logger.CommandCanceled(connection, command, relationalCommand.LogCommandText, context, DbCommandMethod.ExecuteReader,
                        commandId, connection.ConnectionId, startTime, duration, CommandSource.SaveChanges);
            }
            else if (async)
            {
                await logger.CommandErrorAsync(connection, command, relationalCommand.LogCommandText, context, DbCommandMethod.ExecuteReader,
                    commandId, connection.ConnectionId, ex, startTime, duration, CommandSource.SaveChanges, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                logger.CommandError(connection, command, relationalCommand.LogCommandText, context, DbCommandMethod.ExecuteReader,
                    commandId, connection.ConnectionId, ex, startTime, duration, CommandSource.SaveChanges);
            }

            command.Parameters.Clear();
            if (async)
                await command.DisposeAsync().ConfigureAwait(false);
            else
                command.Dispose();
            await CloseAsync(connection, async).ConfigureAwait(false);

            if (ex is DbUpdateException or OperationCanceledException)
                throw;

            IReadOnlyList<IUpdateEntry> entries = failedStatement >= 0 ? ModificationCommands[failedStatement].Entries : AllEntries();
            if (SerializableRetryHelper.IsRetryable(ex))
                throw new DbUpdateConcurrencyException(RelationalStrings.UpdateStoreException, ex, entries);
            throw new DbUpdateException(RelationalStrings.UpdateStoreException, ex, entries);
        }

        // The reader owns the command and the open connection from here, as the reader of an EF command
        // does: disposing it closes both.
        RelationalDataReader relationalReader = new();
        relationalReader.Initialize(connection, command, reader, commandId, logger);
        try
        {
            if (async)
                await ConsumeAsync(relationalReader, cancellationToken).ConfigureAwait(false);
            else
                Consume(relationalReader);
        }
        finally
        {
            if (async)
                await relationalReader.DisposeAsync().ConfigureAwait(false);
            else
                relationalReader.Dispose();
        }
    }

    /// <summary>
    /// Queues each statement of the batch in one pipeline on <paramref name="transaction"/>, sends it,
    /// and returns one reader over the statements' results. The reader holds the result set of each
    /// statement that reads values back, in order, and reports the rows of all the statements.
    /// </summary>
    private async Task<DbDataReader> SendAsync(
        DbCommand command, IRelationalCommand relationalCommand, CamusTransaction transaction, bool async,
        CancellationToken cancellationToken)
    {
        // An interceptor that replaced the command, changed its text or changed its parameters owns it:
        // run it as it is, as one command.
        if (command is not CamusCommand batchCommand
            || command.Connection is not CamusConnection camusConnection
            || !string.Equals(command.CommandText, relationalCommand.CommandText, StringComparison.Ordinal)
            || command.Parameters.Count != relationalCommand.Parameters.Count)
        {
            return async
                ? await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false)
                : command.ExecuteReader();
        }

        string[] texts = statementTexts!;
        CamusPipeline pipeline = transaction.CreatePipeline();
        Task<CamusDataReader>?[] readers = new Task<CamusDataReader>?[texts.Length];
        Task<int>?[] counts = new Task<int>?[texts.Length];

        for (int i = 0; i < texts.Length; i++)
        {
            StatementRange range = statements[i];
            CamusCommand statement = camusConnection.CreateCamusCommand(texts[i]);
            statement.CommandTimeout = batchCommand.CommandTimeout;
            for (int p = range.ParameterStart; p < range.ParameterEnd; p++)
                statement.Parameters.Add((CamusParameter)((CamusParameter)batchCommand.Parameters[p]).Clone());

            if (ResultSetMappings[i].HasFlag(ResultSetMapping.HasResultRow))
                readers[i] = pipeline.QueueReader(statement);
            else
                counts[i] = pipeline.QueueNonQuery(statement);
        }

        try
        {
            await pipeline.SendAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            failedStatement = pipeline.LastFailedStatement;
            throw;
        }

        int[] affected = new int[texts.Length];
        List<CamusDataReader> results = [];
        int total = 0;
        for (int i = 0; i < texts.Length; i++)
        {
            if (readers[i] is { } read)
            {
                CamusDataReader result = await read.ConfigureAwait(false);
                affected[i] = result.RecordsAffected;
                results.Add(result);
            }
            else
            {
                affected[i] = await counts[i]!.ConfigureAwait(false);
            }

            total += Math.Max(affected[i], 0);
        }

        affectedRows = affected;
        return CamusDataReader.OfResults(results, total);
    }

    private List<IUpdateEntry> AllEntries()
    {
        List<IUpdateEntry> entries = [];
        foreach (IReadOnlyModificationCommand modificationCommand in ModificationCommands)
            entries.AddRange(modificationCommand.Entries);
        return entries;
    }

    private static async Task CloseAsync(IRelationalConnection connection, bool async)
    {
        if (async)
            await connection.CloseAsync().ConfigureAwait(false);
        else
            connection.Close();
    }

    // CamusDB reports the rows a statement wrote as a count, not as a result set, and the update generator
    // returns ResultSetMapping.NoResults for a statement that reads nothing back, so EF's consume never
    // checks that count. For a statement with a concurrency condition ([ConcurrencyCheck] / [Timestamp]),
    // check it here: a stale write matches zero rows and must throw DbUpdateConcurrencyException instead
    // of a silent success. A statement with no concurrency token keeps the lenient behavior. A statement
    // that reads values back is checked by EF's consume: it finds no row to read.
    protected override void Consume(RelationalDataReader reader)
        => ConsumeCoreAsync(reader, async: false, CancellationToken.None).GetAwaiter().GetResult();

    protected override Task ConsumeAsync(RelationalDataReader reader, CancellationToken cancellationToken = default)
        => ConsumeCoreAsync(reader, async: true, cancellationToken);

    private async Task ConsumeCoreAsync(RelationalDataReader reader, bool async, CancellationToken cancellationToken)
    {
        // The statements before the first one that reads values back and wrote no row are checked first,
        // so the first stale statement of the batch is the one reported.
        int next = 0;
        if (affectedRows is { } pipelined)
            next = await ThrowIfStaleAsync(reader, pipelined, 0, stopAtResultRow: true, async, cancellationToken).ConfigureAwait(false);

        if (async)
            await base.ConsumeAsync(reader, cancellationToken).ConfigureAwait(false);
        else
            base.Consume(reader);

        int[]? affected = affectedRows
            ?? (ModificationCommands.Count == 1 ? [reader.DbDataReader.RecordsAffected] : null);
        if (affected is not null)
            await ThrowIfStaleAsync(reader, affected, next, stopAtResultRow: false, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Throws <see cref="DbUpdateConcurrencyException"/> for the first statement, from
    /// <paramref name="start"/>, that has a concurrency condition and wrote no row. A statement that
    /// reads values back is left to EF's consume. With <paramref name="stopAtResultRow"/>, the check
    /// stops at the first such statement that wrote no row, and returns its index; otherwise it returns
    /// the count of statements.
    /// </summary>
    private async Task<int> ThrowIfStaleAsync(
        RelationalDataReader reader, int[] affected, int start, bool stopAtResultRow, bool async, CancellationToken cancellationToken)
    {
        for (int i = start; i < affected.Length; i++)
        {
            if (affected[i] != 0)
                continue;

            if (ResultSetMappings[i].HasFlag(ResultSetMapping.HasResultRow))
            {
                if (stopAtResultRow)
                    return i;
                continue;
            }

            if (!HasConcurrencyCondition(ModificationCommands[i]))
                continue;

            // EF's own path for a stale write: it logs the exception, and an interceptor can suppress it.
            if (async)
                await ThrowAggregateUpdateConcurrencyExceptionAsync(reader, i + 1, 1, 0, cancellationToken).ConfigureAwait(false);
            else
                ThrowAggregateUpdateConcurrencyException(reader, i + 1, 1, 0);
        }

        return affected.Length;
    }

    /// <summary>A concurrency condition is a column in the <c>WHERE</c> that is not part of the key: a
    /// concurrency token.</summary>
    private static bool HasConcurrencyCondition(IReadOnlyModificationCommand command)
    {
        IReadOnlyList<IColumnModification> modifications = command.ColumnModifications;
        for (int i = 0; i < modifications.Count; i++)
        {
            if (modifications[i].IsCondition && !modifications[i].IsKey)
                return true;
        }

        return false;
    }
}
