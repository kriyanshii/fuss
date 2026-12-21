package elle

import "time"

// Check runs the six-stage list-append isolation checker.
func Check(history []Op, opts Options) Result {
	start := time.Now()
	opts = opts.withDefaults()

	inf, builder, direct := inferGraph(history)
	addProcessEdges(inf, builder)
	addRealtimeEdges(inf, builder)
	g := builder.build()

	sccs := g.TarjanSCC()
	want := wantedCycles(opts, direct)
	hits, timedOut := searchCycles(g, sccs, opts.CycleSearchTimeout, opts.MaxCyclesPerKind, want)

	anoms := make(map[AnomalyKind][]Anomaly)
	for k, list := range direct {
		if len(list) > 0 {
			anoms[k] = append(anoms[k], list...)
		}
	}
	cyclesFound := 0
	for kind, list := range hits {
		for _, hit := range list {
			anoms[kind] = append(anoms[kind], Anomaly{
				Kind:  kind,
				Cycle: explainHit(inf, hit),
			})
			cyclesFound++
		}
	}

	notModels, passed := projectModels(anoms)
	res := Result{
		Anomalies:    anoms,
		NotModels:    notModels,
		ModelsPassed: passed,
		Stats: CheckStats{
			Txns:         len(inf.nodes),
			Keys:         len(inf.keys),
			Edges:        len(g.Edges),
			SCCs:         len(sccs),
			TimedOutSCCs: timedOut,
			CyclesFound:  cyclesFound,
		},
	}

	disproved := modelsIntersect(notModels, opts.ConsistencyModels)
	if len(opts.Anomalies) > 0 {
		for _, k := range opts.Anomalies {
			if len(anoms[k]) > 0 {
				disproved = true
				break
			}
		}
	}
	if timedOut > 0 && !disproved {
		res.Unknown = true
		res.UnknownReason = "cycle search timeout"
		res.Valid = false
	} else {
		res.Valid = !disproved && !res.Unknown
		if len(opts.Anomalies) > 0 {
			for _, k := range opts.Anomalies {
				if len(anoms[k]) > 0 {
					res.Valid = false
					break
				}
			}
		}
	}
	res.Stats.Elapsed = time.Since(start)
	return res
}

func wantedCycles(opts Options, direct map[AnomalyKind][]Anomaly) map[AnomalyKind]bool {
	// Search every cycle family. Direct anomalies already disprove some
	// models, but 2A still reports every witnessed cycle kind.
	_ = opts
	_ = direct
	return nil
}
