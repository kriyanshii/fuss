package elle

// impliedAnomalies maps a detected kind to weaker kinds it implies.
// Used only for NotModels / ModelsPassed, never to populate Result.Anomalies.
var impliedAnomalies = map[AnomalyKind][]AnomalyKind{
	AnomalyInternal:             {AnomalyG1c},
	AnomalyIncompatibleOrder:    {AnomalyG1a},
	AnomalyG0:                   {AnomalyG1c, AnomalyG0Process},
	AnomalyG0Process:            {AnomalyG1cProcess, AnomalyG0Realtime},
	AnomalyG0Realtime:           {AnomalyG1cRealtime},
	AnomalyG1a:                  {},
	AnomalyG1b:                  {},
	AnomalyG1c:                  {AnomalyG1cProcess},
	AnomalyG1cProcess:           {AnomalyG1cRealtime},
	AnomalyGSingle:              {AnomalyGNonadjacent, AnomalyGSingleProcess},
	AnomalyGSingleProcess:       {AnomalyGNonadjacentProcess, AnomalyGSingleRealtime},
	AnomalyGSingleRealtime:      {AnomalyGNonadjacentRealtime},
	AnomalyGNonadjacent:         {AnomalyG2Item, AnomalyGNonadjacentProcess},
	AnomalyGNonadjacentProcess:  {AnomalyG2ItemProcess, AnomalyGNonadjacentRealtime},
	AnomalyGNonadjacentRealtime: {AnomalyG2ItemRealtime},
	AnomalyLostUpdate:           {AnomalyG2Item},
	AnomalyG2Item:               {AnomalyG2ItemProcess},
	AnomalyG2ItemProcess:        {AnomalyG2ItemRealtime},
	AnomalyDuplicateElements:    {},
}

// modelForbids is the set of anomalies that directly rule out a model.
// Stronger models also inherit weaker models' prohibitions via modelImplies.
var modelForbids = map[Model][]AnomalyKind{
	ModelReadUncommitted: {
		AnomalyG0, AnomalyDuplicateElements,
	},
	ModelReadCommitted: {
		AnomalyG0, AnomalyG1a, AnomalyG1b, AnomalyG1c,
		AnomalyDuplicateElements, AnomalyIncompatibleOrder,
	},
	ModelRepeatableRead: {
		AnomalyG0, AnomalyG1a, AnomalyG1b, AnomalyG1c,
		AnomalyGSingle, AnomalyG2Item, AnomalyLostUpdate,
		AnomalyInternal, AnomalyDuplicateElements, AnomalyIncompatibleOrder,
	},
	ModelSnapshotIsolation: {
		AnomalyG0, AnomalyG1a, AnomalyG1b, AnomalyG1c,
		AnomalyGSingle, AnomalyGNonadjacent, AnomalyLostUpdate,
		AnomalyInternal, AnomalyDuplicateElements, AnomalyIncompatibleOrder,
	},
	ModelStrongSessionSnapshotIso: {
		AnomalyG0, AnomalyG0Process, AnomalyG1a, AnomalyG1b, AnomalyG1c, AnomalyG1cProcess,
		AnomalyGSingle, AnomalyGSingleProcess, AnomalyGNonadjacent, AnomalyGNonadjacentProcess,
		AnomalyLostUpdate, AnomalyInternal, AnomalyDuplicateElements, AnomalyIncompatibleOrder,
	},
	ModelStrongSnapshotIsolation: {
		AnomalyG0, AnomalyG0Process, AnomalyG0Realtime,
		AnomalyG1a, AnomalyG1b, AnomalyG1c, AnomalyG1cProcess, AnomalyG1cRealtime,
		AnomalyGSingle, AnomalyGSingleProcess, AnomalyGSingleRealtime,
		AnomalyGNonadjacent, AnomalyGNonadjacentProcess, AnomalyGNonadjacentRealtime,
		AnomalyLostUpdate, AnomalyInternal, AnomalyDuplicateElements, AnomalyIncompatibleOrder,
	},
	ModelSerializable: {
		AnomalyG0, AnomalyG1a, AnomalyG1b, AnomalyG1c,
		AnomalyGSingle, AnomalyGNonadjacent, AnomalyG2Item, AnomalyLostUpdate,
		AnomalyInternal, AnomalyDuplicateElements, AnomalyIncompatibleOrder,
	},
	ModelStrictSerializable: {
		AnomalyG0, AnomalyG0Process, AnomalyG0Realtime,
		AnomalyG1a, AnomalyG1b, AnomalyG1c, AnomalyG1cProcess, AnomalyG1cRealtime,
		AnomalyGSingle, AnomalyGSingleProcess, AnomalyGSingleRealtime,
		AnomalyGNonadjacent, AnomalyGNonadjacentProcess, AnomalyGNonadjacentRealtime,
		AnomalyG2Item, AnomalyG2ItemProcess, AnomalyG2ItemRealtime,
		AnomalyLostUpdate, AnomalyInternal, AnomalyDuplicateElements, AnomalyIncompatibleOrder,
	},
}

// modelImplies: if a is impossible, every stronger model is impossible.
var modelImplies = map[Model][]Model{
	ModelReadUncommitted:          {ModelReadCommitted},
	ModelReadCommitted:            {ModelRepeatableRead, ModelSnapshotIsolation},
	ModelRepeatableRead:           {ModelSerializable},
	ModelSnapshotIsolation:        {ModelStrongSessionSnapshotIso, ModelSerializable},
	ModelStrongSessionSnapshotIso: {ModelStrongSnapshotIsolation},
	ModelStrongSnapshotIsolation:  {ModelStrictSerializable},
	ModelSerializable:             {ModelStrictSerializable},
}

func closeAnomalies(found map[AnomalyKind][]Anomaly) map[AnomalyKind]struct{} {
	closed := make(map[AnomalyKind]struct{})
	var walk func(AnomalyKind)
	walk = func(k AnomalyKind) {
		if _, ok := closed[k]; ok {
			return
		}
		closed[k] = struct{}{}
		for _, impl := range impliedAnomalies[k] {
			walk(impl)
		}
	}
	for k, list := range found {
		if len(list) == 0 {
			continue
		}
		walk(k)
	}
	return closed
}

func projectModels(found map[AnomalyKind][]Anomaly) (notModels, passed []Model) {
	closed := closeAnomalies(found)
	impossible := make(map[Model]struct{})
	for _, m := range allModels {
		for _, a := range modelForbids[m] {
			if _, ok := closed[a]; ok {
				impossible[m] = struct{}{}
				break
			}
		}
	}
	// If a model is impossible, stronger models are impossible.
	changed := true
	for changed {
		changed = false
		for m := range impossible {
			for _, stronger := range strongerThan(m) {
				if _, ok := impossible[stronger]; !ok {
					impossible[stronger] = struct{}{}
					changed = true
				}
			}
		}
	}
	for _, m := range allModels {
		if _, bad := impossible[m]; bad {
			notModels = append(notModels, m)
		} else {
			passed = append(passed, m)
		}
	}
	return notModels, passed
}

func strongerThan(m Model) []Model {
	seen := map[Model]struct{}{}
	var out []Model
	var walk func(Model)
	walk = func(x Model) {
		for _, s := range modelImplies[x] {
			if _, ok := seen[s]; ok {
				continue
			}
			seen[s] = struct{}{}
			out = append(out, s)
			walk(s)
		}
	}
	walk(m)
	return out
}

func modelsIntersect(not []Model, want []Model) bool {
	bad := make(map[Model]struct{}, len(not))
	for _, m := range not {
		bad[m] = struct{}{}
	}
	for _, m := range want {
		if _, ok := bad[m]; ok {
			return true
		}
	}
	return false
}
