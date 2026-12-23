/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Client;

/// <summary>
/// Which server node each endpoint of a pool reaches, learned from ordinary replies. The router uses it
/// in place of a <c>RoutingNodes=</c> map when the connection string has none.
///
/// <para><b>How an identity is learned.</b> A server that attaches routing advice also names itself in it
/// (<see cref="CamusRoutingAdvice.AnsweringNodeId"/>). The driver knows which endpoint it called, so
/// each reply pairs the two. Nothing is asked for, so discovery costs no round trip. An endpoint that
/// has not answered yet, or whose server does not name itself, has no identity and is reached by the
/// pool's rotation only.</para>
///
/// <para><b>Only pool members are destinations.</b> A reply can say which node an endpoint reaches. It
/// cannot add an address, so a server can never steer traffic or credentials to a place that is not in
/// <c>Endpoint=</c>.</para>
///
/// <para><b>An endpoint that answers as several nodes is not a destination.</b> That is a load balancer,
/// and sending a statement to it does not reach the node the advice names. A changed identity therefore
/// sets the endpoint aside for <see cref="AmbiguityPeriodMs"/>. A load balancer keeps changing and stays
/// aside. A node that was replaced behind its address changes once and is used again after the period.
/// The endpoint stays in the rotation throughout.</para>
///
/// <para>Shared by every connection of one deployment and called on every reply. The usual reply repeats
/// a known identity and takes no lock.</para>
/// </summary>
internal sealed class CamusNodeIdentities
{
    /// <summary>How long an endpoint is not a destination after it answered with a different identity.</summary>
    internal const long AmbiguityPeriodMs = 60_000;

    private sealed class Member(string endpoint)
    {
        public readonly string Endpoint = endpoint;
        public volatile string? NodeId;
        public long AmbiguousUntil;
    }

    private readonly Member[] members;

    private readonly object gate = new();

    public CamusNodeIdentities(IReadOnlyList<string> endpoints)
    {
        members = new Member[endpoints.Count];
        for (int i = 0; i < members.Length; i++)
            members[i] = new Member(endpoints[i]);
    }

    /// <summary>
    /// Records that <paramref name="endpoint"/> answered as <paramref name="nodeId"/>. An endpoint
    /// outside the pool and a reply without an identity change nothing.
    /// </summary>
    public void Observe(string endpoint, string? nodeId, long now)
    {
        if (string.IsNullOrEmpty(nodeId))
            return;

        foreach (Member member in members)
        {
            if (!string.Equals(member.Endpoint, endpoint, StringComparison.OrdinalIgnoreCase))
                continue;

            if (string.Equals(member.NodeId, nodeId, StringComparison.Ordinal))
                return;

            lock (gate)
            {
                if (string.Equals(member.NodeId, nodeId, StringComparison.Ordinal))
                    return;

                // The deadline is written before the identity, so a reader that sees the new identity
                // also sees that it is not settled.
                if (member.NodeId is not null)
                    Volatile.Write(ref member.AmbiguousUntil, now + AmbiguityPeriodMs);
                member.NodeId = nodeId;
            }

            return;
        }
    }

    /// <summary>
    /// The endpoint that reaches <paramref name="nodeId"/>, or null when none is known, settled and
    /// answering. Several endpoints may reach one node, for example by two names of the same host. The
    /// first in pool order that is not in quarantine is used.
    /// </summary>
    public string? EndpointOf(string nodeId, CamusEndpointPool pool, long now)
    {
        foreach (Member member in members)
        {
            if (string.Equals(member.NodeId, nodeId, StringComparison.Ordinal)
                && now >= Volatile.Read(ref member.AmbiguousUntil)
                && !pool.IsQuarantined(member.Endpoint))
                return member.Endpoint;
        }

        return null;
    }
}
