/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.espen7.tapio.cluster.sbr;

import io.github.espen7.tapio.annotation.InternalApi;
import io.github.espen7.tapio.cluster.Member;
import io.github.espen7.tapio.cluster.MemberStatus;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * INTERNAL API：基于外部 {@code Lease} 仲裁多数派/少数派的 SBR 策略。
 */
@InternalApi
public final class LeaseMajority extends DowningStrategy {

    private final String leaseImplementation;
    private final String leaseName;
    private final Duration acquireLeaseDelayForMinority;
    private final Duration releaseAfter;

    public LeaseMajority(
            String leaseImplementation,
            Duration acquireLeaseDelayForMinority,
            Optional<String> role) {
        this(leaseImplementation, "", acquireLeaseDelayForMinority, Duration.ofSeconds(40), role);
    }

    public LeaseMajority(
            String leaseImplementation,
            String leaseName,
            Duration acquireLeaseDelayForMinority,
            Duration releaseAfter,
            Optional<String> role) {
        super(role);
        this.leaseImplementation = leaseImplementation;
        this.leaseName = leaseName == null ? "" : leaseName;
        this.acquireLeaseDelayForMinority = acquireLeaseDelayForMinority;
        this.releaseAfter = releaseAfter == null ? Duration.ofSeconds(40) : releaseAfter;
    }

    public String leaseImplementation() {
        return leaseImplementation;
    }

    public String safeLeaseName(String systemName) {
        return leaseName.isEmpty() ? systemName + "-tapio-sbr" : leaseName;
    }

    public Duration acquireLeaseDelayForMinority() {
        return acquireLeaseDelayForMinority;
    }

    public Duration releaseAfter() {
        return releaseAfter;
    }

    @Override
    protected Decision decide(
            List<Member> eligible,
            List<Member> reachableEligible,
            List<Member> unreachableEligible) {
        if (reachableEligible.size() > unreachableEligible.size()) {
            return Decision.DOWN_UNREACHABLE;
        }
        return Decision.DOWN_REACHABLE;
    }

    /**
     * 判断本侧是否处于少数派分区（等长时按最小地址打破平局，不含最小地址一侧视为少数派）。
     */
    public boolean isInMinority(Set<Member> members, Set<Member> unreachable) {
        int reachableCount = 0;
        int unreachableCount = 0;
        Member lowest = null;
        for (Member m : members) {
            if (m.status() == MemberStatus.Down || m.status() == MemberStatus.Exiting
                    || m.status() == MemberStatus.Joining || m.status() == MemberStatus.WeaklyUp) {
                continue;
            }
            if (role().isPresent() && !m.hasRole(role().get())) {
                continue;
            }
            if (lowest == null || Member.ORDERING.compare(m, lowest) < 0) {
                lowest = m;
            }
            if (unreachable.contains(m)) {
                unreachableCount++;
            } else {
                reachableCount++;
            }
        }
        if (reachableCount > unreachableCount) {
            return false;
        }
        if (reachableCount < unreachableCount) {
            return true;
        }
        return lowest == null || unreachable.contains(lowest);
    }

    /**
     * 兼容计数判断本侧是否处于少数派分区（相等时视为需要延迟抢锁）。
     */
    public boolean isInMinority(int reachableCount, int unreachableCount) {
        return reachableCount <= unreachableCount;
    }
}
