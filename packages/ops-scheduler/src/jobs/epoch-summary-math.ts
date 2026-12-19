/**
 * Pure helpers for epoch summary weights (testable, no DB).
 * Upload-only tiers are followed by a normalized report-reward base, sell
 * reduction and holding redistribution, then penalties and final normalization.
 * Trusted callers supply the captured selling state; allowance credits use the
 * rewarded base share, excluding received redistribution.
 */

export const PRISM_WEIGHT_FORMULA_VERSION = "tier_multiplier_workload_bill_share_mib_x_fraud_report_reward_x_accumulated_allowance_x_sell_allowance_x_penalty_v10";
export const FRAUD_REPORT_BONUS_PERCENTAGES = { critical: 30, high: 20, medium: 10, low: 5 } as const;

export function fraudReportReward(bonusPercentages: readonly number[]): number {
  return 1 + Math.min(100, bonusPercentages.reduce((sum, bonus) => sum + (Number.isFinite(bonus) ? Math.max(0, bonus) : 0), 0)) / 100;
}

export type EmissionTier = "A" | "B" | "C" | "D" | "E";

const TIER_MULTIPLIERS: Record<EmissionTier, number> = {
	A: 1,
	B: 0.8,
	C: 0.2,
	D: 0.08,
	E: 0.0075,
};

export interface TieredWeightInput {
	uid: number | null;
	hotkey: string;
	prismFinalScore: number;
	verifiedUploadedMib: number;
	rawScore: number;
}

export interface TieredWeightResult {
	weights: number[];
	sumRaw: number;
	tiers: EmissionTier[];
	tierCounts: Record<EmissionTier, number>;
	tierRawTotals: Record<EmissionTier, number>;
	tierShares: Record<EmissionTier, number>;
}

export interface WorkloadVolume {
	workload: string;
	verifiedBytes: number;
	billedCredits: number;
}

export interface WorkloadWeight extends WorkloadVolume {
	share: number;
	multiplier: number;
}

export function workloadWeights(volumes: readonly WorkloadVolume[]): WorkloadWeight[] {
	const counted = volumes.map((volume) => {
		const verifiedBytes = safeScore(volume.verifiedBytes);
		return { workload: volume.workload, verifiedBytes, billedCredits: verifiedBytes > 0 ? safeScore(volume.billedCredits) : 0 };
	});
	const bytes = counted.reduce((sum, volume) => sum + volume.verifiedBytes, 0);
	const billed = counted.reduce((sum, volume) => sum + volume.billedCredits, 0);
	return counted.map((volume) => {
		const byteShare = bytes > 0 ? volume.verifiedBytes / bytes : 0;
		if (!(billed > 0)) return { ...volume, share: byteShare, multiplier: 1 };
		const share = volume.billedCredits / billed;
		return { ...volume, share, multiplier: byteShare > 0 ? share / byteShare : 1 };
	});
}

export function computeRawScore(mibByWorkload: Readonly<Record<string, number>>, weights: readonly WorkloadWeight[]): number {
	const multipliers = new Map(weights.map((weight) => [weight.workload, weight.multiplier]));
	const raw = Object.entries(mibByWorkload).reduce((sum, [workload, mib]) => sum + safeScore(mib) * (multipliers.get(workload) ?? 1), 0);
	return Math.round(raw * 1e6) / 1e6;
}

function safeScore(value: number): number {
	return Number.isFinite(value) ? Math.max(0, value) : 0;
}

function compareUidAscNullsLast(a: number | null, b: number | null): number {
	if (a === null && b === null) return 0;
	if (a === null) return 1;
	if (b === null) return -1;
	return a - b;
}

function computeTierCounts(count: number): Record<EmissionTier, number> {
	if (count <= 0) return { A: 0, B: 0, C: 0, D: 0, E: 0 };
	const a = Math.min(count, 30);
	const b = Math.min(count - a, 30);
	const c = Math.min(count - a - b, 30);
	const d = Math.min(count - a - b - c, 30);
	return { A: a, B: b, C: c, D: d, E: count - a - b - c - d };
}

function tierForRank(rank: number, counts: Record<EmissionTier, number>): EmissionTier {
	if (rank < counts.A) return "A";
	if (rank < counts.A + counts.B) return "B";
	if (rank < counts.A + counts.B + counts.C) return "C";
	if (rank < counts.A + counts.B + counts.C + counts.D) return "D";
	return "E";
}

/**
 * Maps base raw scores to tiered normalized weights.
 *
 * Tier membership is based on base_raw descending with deterministic tie-breakers.
 */
export function normalizeWeightsWithEmissionTiers(candidates: TieredWeightInput[]): TieredWeightResult {
	const n = candidates.length;
	const weights = new Array<number>(n).fill(0);
	const tiers = new Array<EmissionTier>(n).fill("E");
	const tierCounts = computeTierCounts(n);
	const tierRawTotals: Record<EmissionTier, number> = { A: 0, B: 0, C: 0, D: 0, E: 0 };
	const tierShares: Record<EmissionTier, number> = { A: 0, B: 0, C: 0, D: 0, E: 0 };

	const ranked = candidates
		.map((candidate, index) => ({
			...candidate,
			index,
			rawScore: safeScore(candidate.rawScore),
			prismFinalScore: safeScore(candidate.prismFinalScore),
			verifiedUploadedMib: safeScore(candidate.verifiedUploadedMib),
		}))
		.sort(
			(left, right) =>
				right.rawScore - left.rawScore ||
				right.prismFinalScore - left.prismFinalScore ||
				right.verifiedUploadedMib - left.verifiedUploadedMib ||
				compareUidAscNullsLast(left.uid, right.uid) ||
				left.hotkey.localeCompare(right.hotkey) ||
				left.index - right.index,
		);

	for (let rank = 0; rank < ranked.length; rank++) {
		const tier = tierForRank(rank, tierCounts);
		const candidate = ranked[rank]!;
		tiers[candidate.index] = tier;
		tierRawTotals[tier] += candidate.rawScore;
	}

	const sumRaw = tierRawTotals.A + tierRawTotals.B + tierRawTotals.C + tierRawTotals.D + tierRawTotals.E;
	const sumWeighted = (Object.keys(tierRawTotals) as EmissionTier[])
		.reduce((sum, tier) => sum + tierRawTotals[tier] * TIER_MULTIPLIERS[tier], 0);
	if (n === 0 || !(sumWeighted > 0)) {
		return { weights, sumRaw, tiers, tierCounts, tierRawTotals, tierShares };
	}

	let lastPositiveIndex = -1;
	for (const candidate of ranked) {
		if (candidate.rawScore <= 0) continue;
		weights[candidate.index] = (candidate.rawScore * TIER_MULTIPLIERS[tiers[candidate.index]!]) / sumWeighted;
		lastPositiveIndex = candidate.index;
	}

	if (lastPositiveIndex >= 0) {
		const total = sumWeights(weights);
		weights[lastPositiveIndex] = Math.max(0, weights[lastPositiveIndex]! + (1 - total));
	}
	for (let index = 0; index < n; index++) tierShares[tiers[index]!] += weights[index]!;

	return { weights, sumRaw, tiers, tierCounts, tierRawTotals, tierShares };
}

export function sumWeights(weights: number[]): number {
	return weights.reduce((s, w) => s + w, 0);
}

export interface SellWeightState {
  multiplier: number;
  holding: number;
  owner: string;
}

export interface EmissionAdjustmentInput {
  tierWeight: number;
  reportReward: number;
  penalty: number;
  sellState: SellWeightState;
}

function normalized(values: number[]): number[] {
  const total = sumWeights(values);
  if (total <= 0) return values.map(() => 0);
  const shares = values.map(value => value / total);
  const last = values.map((value, index) => value > 0 ? index : -1).filter(index => index >= 0).pop()!;
  shares[last] = Math.max(0, shares[last]! + 1 - sumWeights(shares));
  return shares;
}

/** Rewards affect own base once. Holding, not the report bonus, divides received cuts. */
export function adjustEmissionWeights(inputs: readonly EmissionAdjustmentInput[]) {
  const baseWeights = normalized(inputs.map(row => safeScore(row.tierWeight)
    * (Number.isFinite(row.reportReward) ? Math.max(1, Math.min(2, row.reportReward)) : 1)));
  const factor = (value: number) => Math.round(Math.max(0, Math.min(1, safeScore(value))) * 1e10) / 1e10;
  const kept = baseWeights.map((base, i) => base * factor(inputs[i]!.sellState.multiplier));
  const received = inputs.map(() => 0);
  const owners = [...new Set(inputs.map(row => row.sellState.owner))].sort();
  for (const owner of owners) {
    const cut = inputs.reduce((amount, row, i) => row.sellState.owner === owner
      ? amount + baseWeights[i]! - kept[i]! : amount, 0);
    if (cut <= 0) continue;
    const holding = inputs.map((row, i) => row.sellState.owner !== owner && baseWeights[i]! > 0
      && factor(row.sellState.multiplier) === 1 ? factor(row.sellState.holding) : 0);
    const scores = sumWeights(holding) > 0 ? holding : kept;
    const scoreTotal = sumWeights(scores);
    if (scoreTotal > 0) scores.forEach((score, i) => { received[i] = received[i]! + cut * score / scoreTotal; });
  }
  const weights = normalized(inputs.map((row, i) => (kept[i]! + received[i]!) * safeScore(row.penalty)));
  return { baseWeights, received, weights };
}

export function toUint16Weights(weights: readonly number[]): number[] {
  const shares = normalized(weights.map(safeScore));
  const quotas = shares.map(share => share * 65535);
  const units = quotas.map(Math.floor);
  let left = sumWeights(shares) > 0 ? 65535 - sumWeights(units) : 0;
  const order = quotas.map((value, index) => ({ index, fraction: value - units[index]! }))
    .sort((a, b) => b.fraction - a.fraction || a.index - b.index);
  for (const row of order) { if (left <= 0) break; units[row.index] = units[row.index]! + 1; left--; }
  return units;
}

export const BURN_UID = 0;

export interface WorkloadShareCurve {
  zeroBytes: number;
  fullBytes: number;
  decay: number;
}

export function workloadRawShare(paidVerifiedBytes: number, curve: WorkloadShareCurve): number {
  const bytes = safeScore(paidVerifiedBytes);
  if (bytes >= curve.fullBytes) return 1;
  if (bytes <= curve.zeroBytes || curve.fullBytes <= curve.zeroBytes) return 0;
  return (bytes - curve.zeroBytes) / (curve.fullBytes - curve.zeroBytes);
}

export function workloadMinerShare(rawShare: number, previous: { share: number; epochsElapsed: number } | null, decay: number): number {
  const raw = Math.min(1, safeScore(rawShare));
  if (!previous) return raw;
  const prior = Math.min(1, safeScore(previous.share));
  if (raw >= prior) return raw;
  return Math.max(raw, prior - safeScore(decay) * Math.max(1, Math.floor(safeScore(previous.epochsElapsed))));
}

export function servedWeightVector(miners: readonly { uid: number; weight: number }[], minerShare: number, recipientUid = BURN_UID) {
  const share = Math.min(1, safeScore(minerShare));
  const total = sumWeights(miners.map(row => safeScore(row.weight)));
  const uids = [recipientUid];
  const weights = [total > 0 ? 1 - share : 1];
  for (const row of miners) {
    const part = total > 0 ? share * safeScore(row.weight) / total : 0;
    if (row.uid === recipientUid) weights[0] = weights[0]! + part;
    else { uids.push(row.uid); weights.push(part); }
  }
  return { uids, weights, uint16Weights: toUint16Weights(weights) };
}

export interface RewardSnapshotInput extends TieredWeightInput {
  penaltyMultiplier: number;
  sellState: SellWeightState;
  rewardIds: readonly string[];
  normalizedWeight: number;
}

export interface AwardContribution {
  id: string;
  hotkey: string;
  netuid: number;
  bonusPercentage: number;
  appliedAt: Date;
  expiresAt: Date;
  revokedAt: Date | null;
}

/** Trusted services supply award records and evaluation time, independent of participant claims. */
export function recalculateSnapshotAfterRewardExpiry(
  snapshot: readonly RewardSnapshotInput[], awards: readonly AwardContribution[], netuid: number, evaluatedAt: Date,
) {
  const active = new Map(awards.filter((award) => award.netuid === netuid
    && award.appliedAt <= evaluatedAt && award.expiresAt > evaluatedAt
    && (award.revokedAt === null || award.revokedAt > evaluatedAt)).map((award) => [award.id, award]));
  let adjusted = false;
  const rows = snapshot.map((row) => {
    // Only captured IDs can contribute: newer grants never attach to historical work.
    const included = row.rewardIds.flatMap((id) => {
      const award = active.get(id);
      return award?.hotkey === row.hotkey ? [award] : [];
    });
    if (included.length !== row.rewardIds.length) adjusted = true;
    const reward = fraudReportReward(included.map((award) => award.bonusPercentage));
    return { ...row, rewardIds: included.map((award) => award.id), fraudReportReward: reward };
  });
  const tiers = normalizeWeightsWithEmissionTiers(rows);
  const weights = adjusted ? adjustEmissionWeights(rows.map((row, i) => ({
    tierWeight: tiers.weights[i]!, reportReward: row.fraudReportReward,
    penalty: row.penaltyMultiplier, sellState: row.sellState,
  }))).weights : snapshot.map(row => row.normalizedWeight);
  return {
    source: adjusted ? "epoch_summary_reward_expiry_adjusted" : "epoch_summary",
    rewardEvaluatedAt: evaluatedAt,
    weights,
    uint16Weights: toUint16Weights(weights),
    rows: rows.map((row, index) => ({ ...row, normalizedWeight: weights[index]! })),
  };
}
