import type { Api, Model } from "@oh-my-pi/pi-ai";
import { routedModelsAreEqual } from "@oh-my-pi/pi-catalog/models";
import { ThinkingLevel } from "@oh-my-pi/pi-agent-core";
import { getSupportedEfforts } from "@oh-my-pi/pi-catalog/model-thinking";
import { parseModelString, formatModelSelectorValue } from "../../config/model-selector";
import {
	AUTO_THINKING,
	canTurnThinkingOff,
	concreteThinkingLevel,
	parseConfiguredThinkingLevel,
} from "../../thinking/levels";
import type { ConfiguredThinkingLevel } from "../../utils/render-utils";
import { cfgDefaultThinkingLevel } from "../../session/settings";
import { cfgModelRoleStorage } from "../../config/model-settings";
import { formatModelRoleAlias, getKnownRoleIds, getRoleInfo, roleCandidatePool } from "../../config/model-roles";
import { editSessionModelRole, sessionModelPresetInEffect, withModelRoleMutation } from "../../config/model-presets";
import { extractExplicitThinkingSelector, resolveModelRoleValue, scopeAllowList } from "../../config/model-resolver";
import type { ModelRegistry } from "../../config/model-registry";
import type { Settings } from "../../config/settings";
import type { ExtensionModelRoleActions, ModelRoleInfo, ModelRolesConfiguration, RoleModel } from "./types";

export type ModelRoleApiErrorCode =
	| "unavailable"
	| "unknown_role"
	| "invalid_selector"
	| "invalid_scope"
	| "ineligible_model"
	| "unsupported_thinking_level";

export class ModelRoleApiError extends Error {
	readonly code: ModelRoleApiErrorCode;

	constructor(code: ModelRoleApiErrorCode, message: string) {
		super(message);
		this.name = "ModelRoleApiError";
		this.code = code;
	}
}

/** Where one role edit is written. */
type ModelRoleTargetScope = "global" | "project" | "session";

export interface ModelRoleSession extends Omit<ExtensionModelRoleActions, "getScopedModels"> {
	model: Model | undefined;
	scopedModels?: ReadonlyArray<{ model: Model }>;
}

export function getExtensionModelRoles(
	modelRegistry: ModelRegistry,
	settings: Settings | undefined,
	session?: ModelRoleSession,
): ModelRolesConfiguration {
	if (!settings) return { storage: "global", roles: [] };
	const storage = effectiveModelRoleStorage(settings);
	const roles: ModelRoleInfo[] = getKnownRoleIds(settings).map(id => {
		const info = getRoleInfo(id, settings);
		const selector = settings.getModelRole(id) || null;
		const candidates = roleCandidatePool(id, settings, modelRegistry);
		const resolved = selector
			? resolveModelRoleValue(selector, candidates, { settings }).model
			: id === "default"
				? session?.model
				: resolveModelRoleValue(formatModelRoleAlias(id), candidates, { settings }).model;
		return {
			id,
			name: info.name,
			selector,
			provenance: settings.getModelRoleProvenance(id),
			globalSelector: settings.getGlobalModelRole(id) ?? null,
			projectSelector: settings.getProjectModelRole(id) ?? null,
			resolvedModel: resolved ? { provider: resolved.provider, id: resolved.id, name: resolved.name } : null,
			models: candidates.map(model => roleModel(model)),
		};
	});
	return { storage, roles };
}

/** Where role edits land: the session alone when `modelRoleStorage` says so or the session is on a preset. */
function effectiveModelRoleStorage(settings: Settings): ModelRolesConfiguration["storage"] {
	const storage = cfgModelRoleStorage.get(settings);
	return storage === "session" || sessionModelPresetInEffect(settings) ? "session" : storage;
}

/** Thinking levels a role selector may carry for `model`; the same set the model hub offers. */
function roleThinkingLevels(model: Model<Api>): string[] {
	if (!model.reasoning) return [];
	const off = canTurnThinkingOff(model) ? ["off"] : [];
	const auto = model.thinking?.unverified ? [] : [AUTO_THINKING];
	return [...off, ...auto, ...getSupportedEfforts(model).map(String)];
}

function roleModel(model: Model<Api>): RoleModel {
	const thinkingLevels = roleThinkingLevels(model);
	return {
		provider: model.provider,
		id: model.id,
		name: model.name,
		thinkingLevels: thinkingLevels.map(String),
	};
}

/** The explicit thinking selector a role value already carries; model ids that contain a suffix-like tail stay literal. */
function existingExplicitThinking(
	value: string | undefined,
	settings: Settings,
	models: readonly Model<Api>[],
): ConfiguredThinkingLevel | undefined {
	return extractExplicitThinkingSelector(value, settings, {
		isLiteralModelId: (provider, id) => {
			if (provider !== undefined) return models.some(model => model.provider === provider && model.id === id);
			const lowerId = id.toLowerCase();
			return models.some(model => model.id.toLowerCase() === lowerId);
		},
	});
}

export async function setExtensionModelRole(
	modelRegistry: ModelRegistry,
	settings: Settings | undefined,
	session: ModelRoleSession | undefined,
	role: string,
	selector: string | null,
	scope?: "global" | "project",
): Promise<ModelRolesConfiguration> {
	if (!settings) throw new ModelRoleApiError("unavailable", "Model role settings are unavailable");
	if (!session) throw new ModelRoleApiError("unavailable", "Model role mutation is unavailable in this session");
	if (!getKnownRoleIds(settings).includes(role)) {
		throw new ModelRoleApiError("unknown_role", `Unknown model role: ${role}`);
	}
	if (scope !== undefined && scope !== "global" && scope !== "project") {
		throw new ModelRoleApiError("invalid_scope", `Invalid model role scope: ${String(scope)}`);
	}
	if (selector !== null && typeof selector !== "string") {
		throw new ModelRoleApiError("invalid_selector", "Model selector must be a string or null");
	}
	return withModelRoleMutation(role, async () => {
		const configuredStorage = effectiveModelRoleStorage(settings);
		if (configuredStorage !== "project" && scope === "project") {
			throw new ModelRoleApiError("invalid_scope", "Project model role storage is not enabled");
		}
		if (configuredStorage === "session" && scope !== undefined) {
			throw new ModelRoleApiError("invalid_scope", "Model roles are stored in this session; omit the scope");
		}
		const targetScope: ModelRoleTargetScope =
			configuredStorage === "project" ? (scope ?? "project") : configuredStorage;
		if (selector === null) {
			await clearModelRole(settings, session, role, targetScope);
		} else {
			const candidates = roleCandidatePool(role, settings, modelRegistry);
			const parsed = parseModelString(selector, {
				allowMaxSuffix: true,
				allowAutoAlias: true,
				isLiteralModelId: (provider, id) =>
					candidates.some(model => model.provider === provider && model.id === id),
			});
			if (
				!parsed ||
				formatModelSelectorValue(`${parsed.provider}/${parsed.id}`, parsed.thinkingLevel) !== selector
			) {
				throw new ModelRoleApiError("invalid_selector", `Invalid model selector: ${selector}`);
			}
			const model = candidates.find(
				candidate => candidate.provider === parsed.provider && candidate.id === parsed.id,
			);
			if (!model) {
				throw new ModelRoleApiError("ineligible_model", `Model is not eligible for role ${role}: ${selector}`);
			}
			if (parsed.thinkingLevel !== undefined) {
				const availableLevels = roleThinkingLevels(model);
				if (!availableLevels.includes(String(parsed.thinkingLevel))) {
					throw new ModelRoleApiError(
						"unsupported_thinking_level",
						`Thinking level ${parsed.thinkingLevel} is not supported by ${model.provider}/${model.id}`,
					);
				}
			}
			const assigned = await assignModelRole(
				settings,
				session,
				role,
				model,
				`${model.provider}/${model.id}`,
				parsed.thinkingLevel,
				targetScope,
			);
			if (!assigned) {
				throw new ModelRoleApiError("unavailable", `Could not switch to ${model.provider}/${model.id}`);
			}
		}
		await settings.flush();
		return getExtensionModelRoles(modelRegistry, settings, session);
	});
}

export async function assignModelRole(
	settings: Settings,
	session: ModelRoleSession,
	role: string,
	model: Model,
	selector: string,
	thinkingLevel: ConfiguredThinkingLevel | undefined,
	targetScope: ModelRoleTargetScope,
): Promise<boolean> {
	if (targetScope === "session") {
		// Keep `:auto` on the session selector, never in the shared `defaultThinkingLevel`.
		const isAuto = thinkingLevel === AUTO_THINKING;
		const concreteThinking = isAuto || thinkingLevel === undefined ? undefined : thinkingLevel;
		if (role === "default") {
			const switched = await session.setModel(model, "default", {
				selector,
				thinkingLevel:
					isAuto || concreteThinking === undefined ? ThinkingLevel.Inherit : (concreteThinking as ThinkingLevel),
				persist: false,
			});
			if (!switched.switched) return false;
			if (isAuto) session.setThinkingLevel(AUTO_THINKING, false);
			else if (concreteThinking && concreteThinking !== ThinkingLevel.Inherit)
				session.setThinkingLevel(concreteThinking);
		}
		editSessionModelRole(settings, session, role, formatModelSelectorValue(selector, thinkingLevel));
		return true;
	}
	if (role !== "default") {
		const value = formatModelSelectorValue(selector, thinkingLevel);
		if (targetScope === "project") settings.setProjectModelRole(role, value);
		else settings.setModelRole(role, value);
		return true;
	}

	const isAuto = thinkingLevel === AUTO_THINKING;
	const concreteThinking = isAuto || thinkingLevel === undefined ? undefined : thinkingLevel;
	const provenance = settings.getModelRoleProvenance("default");
	const shadowedGlobal =
		cfgModelRoleStorage.get(settings) === "project" &&
		targetScope === "global" &&
		(provenance === "project" ||
			provenance === "overlay" ||
			(provenance === "runtime" && settings.isProjectModelRoleRuntimeOverrideActive("default")));
	const shadowedProject =
		cfgModelRoleStorage.get(settings) === "project" && targetScope === "project" && provenance === "overlay";
	// An assignment without a thinking level keeps the explicit suffix the role already has.
	const existingValue = shadowedGlobal
		? settings.getGlobalModelRole("default")
		: shadowedProject
			? settings.getProjectModelRole("default")
			: settings.getModelRole("default");
	const persistedSelector = formatModelSelectorValue(
		selector,
		isAuto || concreteThinking !== undefined
			? concreteThinking
			: existingExplicitThinking(existingValue, settings, session.getAvailableModels()),
	);
	if (shadowedGlobal) {
		settings.setModelRole("default", persistedSelector);
		if (isAuto) cfgDefaultThinkingLevel.set(settings, AUTO_THINKING);
		return true;
	}
	if (shadowedProject) {
		settings.setProjectModelRole("default", persistedSelector);
		if (isAuto) cfgDefaultThinkingLevel.set(settings, AUTO_THINKING);
		return true;
	}

	const switched = await session.setModel(model, "default", {
		selector,
		thinkingLevel:
			isAuto || concreteThinking === undefined ? ThinkingLevel.Inherit : (concreteThinking as ThinkingLevel),
		persist: false,
	});
	if (!switched.switched) return false;
	if (targetScope === "project") settings.setProjectModelRole("default", persistedSelector);
	else settings.setModelRole("default", persistedSelector);
	if (isAuto) session.setThinkingLevel(AUTO_THINKING, true);
	else if (concreteThinking && concreteThinking !== ThinkingLevel.Inherit) session.setThinkingLevel(concreteThinking);
	return true;
}

export async function clearModelRole(
	settings: Settings,
	session: ModelRoleSession,
	role: string,
	targetScope: ModelRoleTargetScope,
): Promise<Model | undefined> {
	if (targetScope === "session") {
		// Like the model hub, a session edit leaves the live model alone.
		editSessionModelRole(settings, session, role, undefined);
		return undefined;
	}
	const previousEffectiveRoleValue = role === "default" ? settings.getModelRole("default") : undefined;
	if (targetScope === "project") settings.clearProjectModelRole(role);
	else settings.setModelRole(role, undefined);
	if (role !== "default") return undefined;

	const fallbackRoleValue = settings.getModelRole("default");
	const fallbackProvenance = settings.getModelRoleProvenance("default");
	if (!fallbackRoleValue || (fallbackProvenance !== "project" && fallbackProvenance !== "global")) return undefined;
	const availableModels =
		session.scopedModels && session.scopedModels.length > 0
			? scopeAllowList(session.scopedModels)
			: session.getAvailableModels();
	const resolved = resolveModelRoleValue(fallbackRoleValue, availableModels, { settings });
	const liveDiffers = !routedModelsAreEqual(session.model, resolved.model);
	if (!resolved.model || (fallbackRoleValue === previousEffectiveRoleValue && !liveDiffers)) return undefined;

	const fallbackModel = resolved.model;
	const isAuto = resolved.thinkingLevel === AUTO_THINKING;
	let concreteThinking = concreteThinkingLevel(resolved.thinkingLevel);
	let isAutoFromDefault = false;
	if (!resolved.explicitThinkingLevel && !concreteThinking) {
		const defaultLevel = parseConfiguredThinkingLevel(cfgDefaultThinkingLevel.get(settings));
		if (defaultLevel === AUTO_THINKING) isAutoFromDefault = true;
		else if (defaultLevel) concreteThinking = defaultLevel;
	}
	const effectiveIsAuto = isAuto || isAutoFromDefault;
	const switched = await session.setModel(fallbackModel, "default", {
		persist: false,
		thinkingLevel: effectiveIsAuto ? ThinkingLevel.Inherit : (concreteThinking ?? ThinkingLevel.Inherit),
	});
	if (!switched.switched) return undefined;
	if (effectiveIsAuto) session.setThinkingLevel(AUTO_THINKING, true);
	else if (concreteThinking && concreteThinking !== ThinkingLevel.Inherit) session.setThinkingLevel(concreteThinking);
	return fallbackModel;
}
