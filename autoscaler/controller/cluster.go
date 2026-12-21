package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

// pod is one NF instance that is not being deleted.
type pod struct {
	NF, Name, IP string
	Ready        bool
	Created      time.Time
}

// snapshot is what the cluster looks like now.
type snapshot struct {
	Pods     []pod
	Replicas map[string]int // wanted instances per NF
}

// cluster is the part of Kubernetes the controller needs.
type cluster interface {
	snapshot(ctx context.Context) (*snapshot, error)
	scale(ctx context.Context, nf string, replicas int) error
	// deleteFirst makes a pod the one to go when its Deployment shrinks.
	deleteFirst(ctx context.Context, podName string) error
}

type kube struct {
	api kubernetes.Interface
	ns  string
}

func deployment(nf string) string { return "free5gc-" + strings.ToLower(nf) }

func (k *kube) snapshot(ctx context.Context) (*snapshot, error) {
	s := &snapshot{Replicas: map[string]int{}}
	deps, err := k.api.AppsV1().Deployments(k.ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	for _, d := range deps.Items {
		i := slices.IndexFunc(nfNames, func(nf string) bool { return deployment(nf) == d.Name })
		if i >= 0 && d.Spec.Replicas != nil {
			s.Replicas[nfNames[i]] = int(*d.Spec.Replicas)
		}
	}
	pods, err := k.api.CoreV1().Pods(k.ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	// [LB 1219] Pods of the gateway too (free5gc-n2gw-*): they are read and get the
	// instance table. Its Deployment stays out of Replicas, nothing scales it.
	nfs := agentNFs()
	for _, p := range pods.Items {
		i := slices.IndexFunc(nfs, func(nf string) bool { return strings.HasPrefix(p.Name, deployment(nf)+"-") })
		if i < 0 || p.DeletionTimestamp != nil {
			continue
		}
		ready := p.Status.Phase == corev1.PodRunning && p.Status.PodIP != "" && slices.ContainsFunc(p.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
		})
		s.Pods = append(s.Pods, pod{NF: nfs[i], Name: p.Name, IP: p.Status.PodIP, Ready: ready, Created: p.CreationTimestamp.Time})
	}
	return s, nil
}

func (k *kube) scale(ctx context.Context, nf string, replicas int) error {
	patch := fmt.Appendf(nil, `{"spec":{"replicas":%d}}`, replicas)
	_, err := k.api.AppsV1().Deployments(k.ns).Patch(ctx, deployment(nf), types.MergePatchType, patch, metav1.PatchOptions{}, "scale")
	return err
}

func (k *kube) deleteFirst(ctx context.Context, podName string) error {
	patch := []byte(`{"metadata":{"annotations":{"controller.kubernetes.io/pod-deletion-cost":"-100"}}}`)
	_, err := k.api.CoreV1().Pods(k.ns).Patch(ctx, podName, types.MergePatchType, patch, metav1.PatchOptions{})
	return err
}
