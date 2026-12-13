using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Update;

namespace CamusDB.EntityFrameworkCore;

/// <summary>
/// Creates the <see cref="CamusModificationCommandBatch"/> batches of <c>SaveChanges</c>. A batch holds
/// at most the context's <c>MaxBatchSize</c> rows (<see cref="CamusDBDbContextOptionsBuilder.MaxBatchSize"/>),
/// or <see cref="CamusModificationCommandBatch.DefaultMaxBatchSize"/> when the context does not set it,
/// and never more than <see cref="CamusModificationCommandBatch.MaxStatementsPerBatch"/>.
/// </summary>
public sealed class CamusModificationCommandBatchFactory : IModificationCommandBatchFactory
{
    private readonly ModificationCommandBatchFactoryDependencies _dependencies;

    private readonly int _maxBatchSize;

    public CamusModificationCommandBatchFactory(ModificationCommandBatchFactoryDependencies dependencies, IDbContextOptions options)
    {
        _dependencies = dependencies;
        _maxBatchSize = Math.Min(
            options.FindExtension<CamusDBOptionsExtension>()?.MaxBatchSize ?? CamusModificationCommandBatch.DefaultMaxBatchSize,
            CamusModificationCommandBatch.MaxStatementsPerBatch);
    }

    public ModificationCommandBatch Create() => new CamusModificationCommandBatch(_dependencies, _maxBatchSize);
}
