
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Client.Transport.Batching;

/// <summary>
/// A statement's registration on one stream slot: the id the server minted, the parameter names it
/// published, and — critically — the id of the transport the PREPARE was actually written to.
///
/// <para>A server-side handle is only meaningful on the stream that minted it, so the transport id is
/// what makes an entry checkable. When a slot's stream faults and is rebuilt, its new transport gets a
/// new id, every cached entry for that slot stops matching, and the statement is transparently prepared
/// again. No invalidation callback is needed: staleness is a comparison, not an event.</para>
///
/// <para><see cref="Use"/> is shared by every copy of the entry. It counts the executions that name the
/// id and are not answered yet, and it holds the CLOSE of the registration until the last of them is
/// answered.</para>
/// </summary>
internal readonly record struct PreparedSlotEntry(long TransportId, int StatementId, string[] ParameterNames)
{
    /// <summary>The executions that hold this registration, and whether its CLOSE was asked for.</summary>
    public PreparedUse Use { get; } = new();
}

/// <summary>
/// The executions that hold one registration, and whether its CLOSE was asked for.
///
/// <para><b>Why a CLOSE must wait.</b> The server runs a CLOSE at once, on the stream's concurrent path:
/// it carries no transaction handle, so nothing chains it. A statement of a transaction runs only after
/// the statements before it in that transaction, and the server resolves its statement id only then. A
/// CLOSE written after a pipeline can therefore remove an id that a statement of that pipeline has not
/// resolved yet. That statement then fails with <c>CADB0520</c> ("not prepared on this stream"). The
/// driver evicts registrations on its own (<c>MaxAutoPrepare</c>), so a correct caller can meet this.
/// The CLOSE is therefore sent only when no held execution is left.</para>
///
/// <para>A hold is taken before the op is built, and released when the server answered the op, or when
/// the op failed without an answer. After the CLOSE is asked for, no new hold is given: the registration
/// is already out of its slot's cache, so a late caller registers the statement again.</para>
/// </summary>
internal sealed class PreparedUse
{
    // The low bits count the holders. This bit marks a CLOSE that was asked for.
    private const int CloseAsked = 1 << 30;

    private int state;

    /// <summary>Holders now. For tests.</summary>
    internal int Holders => Volatile.Read(ref state) & ~CloseAsked;

    /// <summary>True when the CLOSE was asked for. For tests.</summary>
    internal bool IsClosing => (Volatile.Read(ref state) & CloseAsked) != 0;

    /// <summary>Takes a hold. False when the CLOSE was asked for: the caller must not name this id.</summary>
    public bool TryAcquire()
    {
        while (true)
        {
            int current = Volatile.Read(ref state);
            if ((current & CloseAsked) != 0)
                return false;

            if (Interlocked.CompareExchange(ref state, current + 1, current) == current)
                return true;
        }
    }

    /// <summary>
    /// Releases a hold. True when it was the last hold of a registration whose CLOSE was asked for: the
    /// caller then sends the CLOSE. Exactly one caller gets true, because only one decrement reaches zero
    /// holders.
    /// </summary>
    public bool Release() => Interlocked.Decrement(ref state) == CloseAsked;

    /// <summary>
    /// Asks for the CLOSE. True when no execution holds the registration: the caller sends the CLOSE now.
    /// False when executions hold it, and then the last <see cref="Release"/> sends it. False also when
    /// the CLOSE was already asked for.
    /// </summary>
    public bool RequestClose()
    {
        while (true)
        {
            int current = Volatile.Read(ref state);
            if ((current & CloseAsked) != 0)
                return false;

            if (Interlocked.CompareExchange(ref state, current | CloseAsked, current) == current)
                return current == 0;
        }
    }
}

/// <summary>
/// Raised when an execution is about to be written to a transport that is not the one its prepared
/// statement was registered on.
///
/// <para>The check happens immediately before the write, which is the only place it can be conclusive:
/// anywhere earlier and the transport could still be rebuilt in between. Without it the op would travel
/// to a stream that never saw the PREPARE and come back as an unknown-statement error — the same
/// outcome, but only after a needless round trip. Callers treat this as "re-prepare and retry once",
/// never as a user-facing failure.</para>
/// </summary>
internal sealed class PreparedStatementStaleException()
    : Exception("The prepared statement's stream was rebuilt before this execution could be written");
