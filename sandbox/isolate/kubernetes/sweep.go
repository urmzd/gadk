package kubernetes

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// leaseNamePrefix starts the name of each owner's Lease.
const leaseNamePrefix = "sandbox-owner-"

// microTime is the API's MicroTime layout, which a Lease's renewTime uses.
const microTime = "2006-01-02T15:04:05.000000Z07:00"

// sweepEvery is how often Run sweeps, in Lease renewals.
const sweepEvery = 3

// Run keeps this owner's Lease renewed and sweeps orphaned pods until ctx
// ends, then returns ctx's error. Start refuses while Run is not renewing,
// so start Run before the first Start and keep it running while instances
// are in use. A failed renewal or sweep is retried at the next tick; onError
// (nil ignores) hears about it.
func (d *Driver) Run(ctx context.Context, onError func(error)) error {
	if onError == nil {
		onError = func(error) {}
	}
	every := d.cfg.LeaseDuration / 3
	tick := time.NewTicker(every)
	defer tick.Stop()
	for n := 0; ; n++ {
		if err := d.renew(ctx); err != nil && ctx.Err() == nil {
			onError(fmt.Errorf("isolate: kubernetes: renew the owner Lease: %w", err))
		}
		if n%sweepEvery == 0 {
			if _, err := d.Sweep(ctx); err != nil && ctx.Err() == nil {
				onError(err)
			}
		}
		select {
		case <-ctx.Done():
			d.renewed.Store(0)
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func (d *Driver) leaseName(owner string) string { return leaseNamePrefix + owner }

// renew writes this owner's Lease with the time now, creating it when it is
// missing.
func (d *Driver) renew(ctx context.Context) error {
	now := time.Now()
	holder := d.cfg.Owner
	seconds := int32(d.cfg.LeaseDuration / time.Second) //nolint:gosec // validate bounds it to an hour
	renewed := now.UTC().Format(microTime)
	spec := leaseSpec{HolderIdentity: &holder, LeaseDurationSeconds: &seconds, RenewTime: &renewed}
	err := d.api.patchLease(ctx, d.leaseName(holder), spec)
	if isNotFound(err) {
		err = d.api.createLease(ctx, &lease{
			APIVersion: "coordination.k8s.io/v1", Kind: "Lease",
			Metadata: objectMeta{Name: d.leaseName(holder), Labels: map[string]string{DriverLabel: driverValue, OwnerLabel: holder}},
			Spec:     spec,
		})
	}
	if err != nil {
		return err
	}
	d.renewed.Store(now.UnixNano())
	return nil
}

// leaseFresh reports whether Run renewed the owner Lease within half its
// duration, so peers still see this owner as live for at least as long.
func (d *Driver) leaseFresh() bool {
	at := d.renewed.Load()
	return at != 0 && time.Since(time.Unix(0, at)) < d.cfg.LeaseDuration/2
}

// expired reports whether l was last renewed more than twice its duration
// ago: the slack covers clocks that differ between processes.
func expired(l lease, now time.Time) bool {
	if l.Spec.RenewTime == nil {
		return true
	}
	renewed, err := time.Parse(microTime, *l.Spec.RenewTime)
	if err != nil {
		renewed, err = time.Parse(time.RFC3339Nano, *l.Spec.RenewTime)
	}
	if err != nil {
		return true
	}
	duration := DefaultLeaseDuration
	if l.Spec.LeaseDurationSeconds != nil && *l.Spec.LeaseDurationSeconds > 0 {
		duration = time.Duration(*l.Spec.LeaseDurationSeconds) * time.Second
	}
	return now.Sub(renewed) > 2*duration
}

// Sweep deletes the pods no live process holds, and returns how many it
// deleted:
//
//   - pods that have ended (activeDeadlineSeconds, a dead workload);
//   - pods of this owner that this process did not start, left by an
//     earlier process with the same owner;
//   - pods whose owner's Lease is missing or expired, once they are older
//     than twice the Lease duration.
//
// It also deletes owner Leases that expired and hold no pod.
func (d *Driver) Sweep(ctx context.Context) (int, error) {
	selector := DriverLabel + "=" + driverValue
	pods, err := d.api.listPods(ctx, selector)
	if err != nil {
		return 0, fmt.Errorf("isolate: kubernetes: sweep: %w", err)
	}
	leases, err := d.api.listLeases(ctx, selector)
	if err != nil {
		return 0, fmt.Errorf("isolate: kubernetes: sweep: %w", err)
	}
	now := time.Now()
	byOwner := map[string]lease{}
	for _, l := range leases {
		if l.Spec.HolderIdentity != nil {
			byOwner[*l.Spec.HolderIdentity] = l
		}
	}
	held := map[string]bool{}
	removed := 0
	var errs []error
	for _, p := range pods {
		owner := p.Metadata.Labels[OwnerLabel]
		if p.Metadata.DeletionTimestamp != nil {
			continue
		}
		var why string
		switch {
		case ended(&p):
			why = "ended"
		case owner == d.cfg.Owner:
			if _, ok := d.live.Load(p.Metadata.Name); !ok {
				why = "left by an earlier process of this owner"
			}
		default:
			l, ok := byOwner[owner]
			if ok && !expired(l, now) {
				break
			}
			created, err := time.Parse(time.RFC3339, p.Metadata.CreationTimestamp)
			if err == nil && now.Sub(created) > 2*d.cfg.LeaseDuration {
				why = "its owner is gone"
			}
		}
		if why == "" {
			held[owner] = true
			continue
		}
		if err := d.api.deletePod(ctx, p.Metadata.Name); err != nil {
			errs = append(errs, fmt.Errorf("delete pod %s (%s): %w", p.Metadata.Name, why, err))
			continue
		}
		removed++
	}
	for owner, l := range byOwner {
		if owner != d.cfg.Owner && !held[owner] && expired(l, now) {
			if err := d.api.deleteLease(ctx, l.Metadata.Name); err != nil {
				errs = append(errs, fmt.Errorf("delete lease %s: %w", l.Metadata.Name, err))
			}
		}
	}
	if len(errs) > 0 {
		return removed, fmt.Errorf("isolate: kubernetes: sweep: %w", errors.Join(errs...))
	}
	return removed, nil
}
