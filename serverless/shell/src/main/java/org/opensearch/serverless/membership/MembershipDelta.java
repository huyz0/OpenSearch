/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.membership;

import java.util.HashSet;
import java.util.Set;

/**
 * What changed between two observations of membership.
 *
 * <p>A delta is a hint, not an event log: a node that misses one still converges on the next refresh,
 * because {@link MembershipSource#current()} is always the full truth as observed.
 */
public final class MembershipDelta {

    private final Set<NodeLease> joined;
    private final Set<NodeLease> left;

    /**
     * Creates a delta between two observations.
     *
     * @param joined leases newly observed
     * @param left leases no longer observed or newly expired
     */
    public MembershipDelta(Set<NodeLease> joined, Set<NodeLease> left) {
        this.joined = Set.copyOf(joined);
        this.left = Set.copyOf(left);
    }

    /**
     * The delta between two observations, by member rather than by lease: a renewal moves only the expiry, and a lease
     * compared whole made every renewal a departure and a join of the same live process.
     *
     * @param previous what was observed before
     * @param live what is observed now
     * @return the members that joined and those that left
     */
    public static MembershipDelta between(Set<NodeLease> previous, Set<NodeLease> live) {
        final Set<Member> liveMembers = new HashSet<>();
        live.forEach(lease -> liveMembers.add(Member.of(lease)));
        final Set<Member> previousMembers = new HashSet<>();
        previous.forEach(lease -> previousMembers.add(Member.of(lease)));
        final Set<NodeLease> joined = new HashSet<>();
        live.stream().filter(lease -> previousMembers.contains(Member.of(lease)) == false).forEach(joined::add);
        final Set<NodeLease> left = new HashSet<>();
        previous.stream().filter(lease -> liveMembers.contains(Member.of(lease)) == false).forEach(left::add);
        return new MembershipDelta(joined, left);
    }

    /** One member as a delta sees it: everything a lease says but when it runs out. */
    private record Member(String nodeId, String ephemeralId, String address, Set<String> roles, boolean revoked) {
        static Member of(NodeLease lease) {
            return new Member(lease.nodeId(), lease.ephemeralId(), lease.address(), lease.roles(), lease.revoked());
        }
    }

    /**
     * Returns the leases newly observed.
     *
     * @return the joined leases
     */
    public Set<NodeLease> joined() {
        return joined;
    }

    /**
     * Returns the leases that disappeared or expired.
     *
     * @return the departed leases
     */
    public Set<NodeLease> left() {
        return left;
    }

    /**
     * Reports whether this delta is empty.
     *
     * @return true when nothing changed
     */
    public boolean isEmpty() {
        return joined.isEmpty() && left.isEmpty();
    }

    /**
     * Tells each listener of this delta, unless it is empty. Called outside the membership's lock.
     *
     * @param listeners the listeners
     */
    void tell(java.util.List<java.util.function.Consumer<MembershipDelta>> listeners) {
        if (isEmpty() == false) {
            listeners.forEach(listener -> listener.accept(this));
        }
    }

    @Override
    public String toString() {
        return "MembershipDelta[joined=" + joined.size() + ", left=" + left.size() + "]";
    }
}
