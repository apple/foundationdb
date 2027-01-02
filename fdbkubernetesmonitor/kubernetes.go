// kubernetes.go
//
// This source file is part of the FoundationDB open source project
//
// Copyright 2023 Apple Inc. and the FoundationDB project authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"strconv"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/util/retry"

	"github.com/apple/foundationdb/fdbkubernetesmonitor/api"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var _ toolscache.ResourceEventHandler = (*kubernetesClient)(nil)

// kubernetesClient is a wrapper around the Kubernetes API.
type kubernetesClient struct {
	// TimestampFeed is a channel where the kubernetes client will send updates with
	// the values from api.OutdatedConfigMapAnnotation. If the api.IsolateProcessGroupAnnotation is changed the current
	// timestamp will be sent to the channel to force the monitor to change its configuration accordingly.
	TimestampFeed chan int64

	// Logger is the logger we use for this client.
	Logger logr.Logger

	// Adds the controller runtime client to the kubernetesClient.
	client.Client

	// namespace defines the namespace where the pod that hosts the fdbkubernetesmonitor instance is running in.
	namespace string

	// podName defines the Pod name where the fdbkubernetesmonitor instance is running in.
	podName string

	// nodeName defines the node name of the Pod where the fdbkubernetesmonitor instance is running in.
	// This value is only set if the fdbkubernetesmonitor should watch node events.
	nodeName string

	// annotationMutex serializes updateAnnotationsOnPod. The update reads the annotations and applies the full set
	// again, so concurrent updates could otherwise drop the keys of each other.
	annotationMutex sync.Mutex
}

func setupCache(namespace string, podName string, nodeName string) (client.WithWatch, cache.Cache, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, nil, err
	}

	return setupCacheWithConfig(config, namespace, podName, nodeName)
}

func setupCacheWithConfig(config *rest.Config, namespace string, podName string, nodeName string) (client.WithWatch, cache.Cache, error) {
	scheme := runtime.NewScheme()
	err := clientgoscheme.AddToScheme(scheme)
	if err != nil {
		return nil, nil, err
	}

	// Discovery can fail before the informers start retrying. Register each new resource
	// used by the cache or write client here with its Kubernetes scope.
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{corev1.SchemeGroupVersion})
	mapper.Add(corev1.SchemeGroupVersion.WithKind("Pod"), meta.RESTScopeNamespace)
	mapper.Add(corev1.SchemeGroupVersion.WithKind("Node"), meta.RESTScopeRoot)

	internalCache, err := cache.New(config, cache.Options{
		Scheme: scheme,
		Mapper: mapper,
		DefaultNamespaces: map[string]cache.Config{
			namespace: {},
		},
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Pod{}: {
				Field: fields.OneTermEqualSelector(metav1.ObjectNameField, podName),
			},
			&corev1.Node{}: {
				Field: fields.OneTermEqualSelector(metav1.ObjectNameField, nodeName),
			},
		},
	})

	if err != nil {
		return nil, nil, err
	}

	// Create the new client for writes. This client will also be used to setup the cache.
	internalClient, err := client.NewWithWatch(config, client.Options{
		Scheme: scheme,
		Mapper: mapper,
		Cache: &client.CacheOptions{
			Reader:       internalCache,
			Unstructured: false,
		},
	})
	if err != nil {
		return nil, nil, err
	}

	return internalClient, internalCache, nil
}

// createPodClient creates a new client for working with the pod object.
func createPodClient(ctx context.Context, logger logr.Logger, enableNodeWatcher bool, setupCache func(string, string, string) (client.WithWatch, cache.Cache, error)) (*kubernetesClient, error) {
	namespace := os.Getenv("FDB_POD_NAMESPACE")
	podName := os.Getenv("FDB_POD_NAME")
	nodeName := os.Getenv("FDB_NODE_NAME")

	internalClient, internalCache, err := setupCache(namespace, podName, nodeName)
	if err != nil {
		return nil, err
	}

	podClient := &kubernetesClient{
		podName:       podName,
		namespace:     namespace,
		TimestampFeed: make(chan int64, 10),
		Logger:        logger,
		Client:        internalClient,
	}

	if enableNodeWatcher {
		podClient.nodeName = nodeName
	}

	// Fetch the informer for the Pod resource.
	podInformer, err := internalCache.GetInformer(ctx, &corev1.Pod{})
	if err != nil {
		return nil, err
	}

	// Set up an event handler to make sure we get events for the Pod and directly reload the information.
	_, err = podInformer.AddEventHandler(podClient)
	if err != nil {
		return nil, err
	}

	if enableNodeWatcher {
		var nodeInformer cache.Informer
		// Fetch the informer for the node resource.
		nodeInformer, err = internalCache.GetInformer(ctx, &corev1.Node{})
		if err != nil {
			return nil, err
		}

		// Set up an event handler to make sure we get events for the node and directly reload the information.
		_, err = nodeInformer.AddEventHandler(podClient)
		if err != nil {
			return nil, err
		}
	}

	if err := startAndSyncCache(ctx, logger, internalCache); err != nil {
		return nil, err
	}
	return podClient, nil
}

func startAndSyncCache(ctx context.Context, logger logr.Logger, internalCache cache.Cache) error {
	// The cache must outlive the initial sync. A startup error must also unblock WaitForCacheSync.
	syncCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	go func() {
		if err := internalCache.Start(ctx); err != nil {
			cancel(err)
		}
	}()

	started := time.Now()
	synced := make(chan bool, 1)
	go func() { synced <- internalCache.WaitForCacheSync(syncCtx) }()

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	delayed := false
	for {
		select {
		case ready := <-synced:
			if err := context.Cause(syncCtx); err != nil {
				return err
			}
			if !ready {
				return fmt.Errorf("failed to synchronize Kubernetes cache")
			}
			if delayed {
				logger.Info("Kubernetes cache synchronized", "elapsed", time.Since(started))
			}
			return nil
		case <-ticker.C:
			delayed = true
			logger.Info("Waiting for Kubernetes cache sync before starting fdbserver", "elapsed", time.Since(started))
		}
	}
}

// getPodMetadata returns a copy of the pod metadata.
//
// The Pod is read as a typed corev1.Pod and not as a metav1.PartialObjectMetadata on purpose: the event handler of the
// kubernetesClient is registered on the typed Pod informer, while the cache serves PartialObjectMetadata reads from a
// separate metadata informer with its own watch. A client-go informer updates its store before it notifies the event
// handlers, so reading through the same typed informer guarantees that a reader that was triggered by an event, e.g.
// a change of the api.IsolateProcessGroupAnnotation, sees at least the state that caused the event. Reading the
// metadata informer could return an older state and, as no further event is sent, the change would be missed.
func (podClient *kubernetesClient) getPodMetadata(ctx context.Context) (*metav1.PartialObjectMetadata, error) {
	pod := &corev1.Pod{}
	err := podClient.Client.Get(ctx, client.ObjectKey{Namespace: podClient.namespace, Name: podClient.podName}, pod)
	if err != nil {
		return nil, err
	}

	return &metav1.PartialObjectMetadata{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Pod",
			APIVersion: corev1.SchemeGroupVersion.String(),
		},
		ObjectMeta: pod.ObjectMeta,
	}, nil
}

// getNodeMetadata returns a copy of the node metadata. Like getPodMetadata this reads the typed Node, to use the same
// informer that the event handler is registered on.
func (podClient *kubernetesClient) getNodeMetadata(ctx context.Context) (*metav1.PartialObjectMetadata, error) {
	// Only if the fdb-kubernetes-monitor is watching node events we should be returning the node metadata.
	if podClient.nodeName == "" {
		return nil, nil
	}

	node := &corev1.Node{}
	err := podClient.Client.Get(ctx, client.ObjectKey{Name: podClient.nodeName}, node)
	if err != nil {
		return nil, err
	}

	return &metav1.PartialObjectMetadata{
		TypeMeta: metav1.TypeMeta{
			Kind:       "Node",
			APIVersion: corev1.SchemeGroupVersion.String(),
		},
		ObjectMeta: node.ObjectMeta,
	}, nil
}

// retrieveEnvironmentVariables extracts the environment variables we have for
// an argument into a map.
func retrieveEnvironmentVariables(customEnvironment map[string]string, argument api.Argument, target map[string]string) {
	if argument.Source != "" {
		value, err := argument.LookupEnv(customEnvironment)
		if err == nil {
			target[argument.Source] = value
		}
	}
	if argument.Values != nil {
		for _, childArgument := range argument.Values {
			retrieveEnvironmentVariables(customEnvironment, childArgument, target)
		}
	}
}

// updateAnnotations updates annotations on the pod after loading new
// configuration.
func (podClient *kubernetesClient) updateAnnotations(ctx context.Context, monitor *monitor) error {
	// The state is replaced by other goroutines, so work on a snapshot.
	monitor.mutex.Lock()
	activeConfiguration := monitor.activeConfiguration
	activeConfigurationBytes := monitor.activeConfigurationBytes
	monitor.mutex.Unlock()
	customEnvironment := monitor.copyCustomEnvironment()

	environment := make(map[string]string)
	for _, argument := range activeConfiguration.Arguments {
		retrieveEnvironmentVariables(customEnvironment, argument, environment)
	}
	environment["BINARY_DIR"] = path.Dir(activeConfiguration.BinaryPath)

	stagedVersions, err := getStagedVersions()
	if err != nil {
		podClient.Logger.Error(err, "Could not list staged versions", "sharedBinaryDir", sharedBinaryDir)
	} else {
		monitor.setStagedVersions(formatStagedVersions(stagedVersions))
	}

	// If the listing failed keep reporting the last known value, omitting the key would look like nothing is staged.
	if value, known := monitor.getStagedVersions(); known {
		environment[api.StagedVersionsKey] = value
	}

	jsonEnvironment, err := json.Marshal(environment)
	if err != nil {
		return err
	}

	return podClient.updateAnnotationsOnPod(ctx, map[string]string{
		api.CurrentConfigurationAnnotation: string(activeConfigurationBytes),
		api.EnvironmentAnnotation:          string(jsonEnvironment),
	})
}

// updateFdbClusterTimestampAnnotation updates the ClusterFileChangeDetectedAnnotation annotation on the pod
// after a change to the fdb.cluster file was detected, e.g. because the coordinators were changed.
func (podClient *kubernetesClient) updateFdbClusterTimestampAnnotation(ctx context.Context) error {
	return podClient.updateAnnotationsOnPod(ctx, map[string]string{
		api.ClusterFileChangeDetectedAnnotation: strconv.FormatInt(time.Now().Unix(), 10),
	})
}

// updateAnnotationsOnPod will update the annotations with the provided annotationChanges. If an annotation exists, it
// will be updated if the annotation is absent it will be added.
func (podClient *kubernetesClient) updateAnnotationsOnPod(ctx context.Context, annotationChanges map[string]string) error {
	podClient.annotationMutex.Lock()
	defer podClient.annotationMutex.Unlock()

	podMetadata, err := podClient.getPodMetadata(ctx)
	if err != nil {
		return err
	}

	if podMetadata == nil {
		return fmt.Errorf("pod client has no metadata present")
	}

	if !podMetadata.DeletionTimestamp.IsZero() {
		return fmt.Errorf("pod is marked for deletion, cannot update annotations")
	}

	// If any error occurs during the update of the annotations, make sure we retry it.
	return retry.OnError(retry.DefaultRetry, func(err error) bool {
		podClient.Logger.Error(err, "could not update annotations of pod")
		// If the pod is marked for deletion, we don't have to retry the patch.
		if !podMetadata.DeletionTimestamp.IsZero() {
			return false
		}

		// If the resource is not found or the process is forbidden to update the metadata, don't retry it.
		if k8serrors.IsNotFound(err) || k8serrors.IsForbidden(err) {
			return false
		}

		return true
	}, func() error {
		currentAnnotations := podMetadata.Annotations
		if len(currentAnnotations) == 0 {
			currentAnnotations = map[string]string{}
		}

		var hasChanges bool
		for key, val := range annotationChanges {
			currentValue, present := currentAnnotations[key]
			if !present || currentValue != val {
				podClient.Logger.Info("update annotation with new value", "annotation", key, "currentValue", currentValue, "newValue", val, "present", present)
				currentAnnotations[key] = val
				hasChanges = true
			}
		}

		// If no changes are present, we can skip the patch.
		if !hasChanges {
			return nil
		}

		unstructuredPod, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&corev1.Pod{
			TypeMeta: metav1.TypeMeta{
				Kind:       "Pod",
				APIVersion: "v1",
			},
			ObjectMeta: metav1.ObjectMeta{
				Namespace:   podMetadata.Namespace,
				Name:        podMetadata.Name,
				Annotations: currentAnnotations,
			},
		})
		if err != nil {
			return err
		}

		return podClient.Apply(
			context.Background(),
			client.ApplyConfigurationFromUnstructured(&unstructured.Unstructured{Object: unstructuredPod}),
			client.FieldOwner("fdb-kubernetes-monitor"),
			client.ForceOwnership)
	})
}

// OnAdd is called when an object is added.
func (podClient *kubernetesClient) OnAdd(_ any, _ bool) {}

// OnUpdate is also called when a re-list happens, and it will
// get called even if nothing changed. This is useful for periodically
// evaluating or syncing something.
func (podClient *kubernetesClient) OnUpdate(prevObj, newObj any) {
	switch castedObj := newObj.(type) {
	case *corev1.Pod:
		podClient.Logger.Info("Got event for OnUpdate for Pod resource", "name", castedObj.Name, "namespace", castedObj.Namespace, "generation", castedObj.Generation)
		// If the IsolateProcessGroupAnnotation changes, force a reload of the configuration to make sure the processes
		// will be shutdown or started.
		var previousIsolateProcessGroupAnnotationValue string
		prevPod, ok := prevObj.(*corev1.Pod)
		if ok && prevPod != nil {
			previousAnnotations := prevPod.Annotations
			if previousAnnotations != nil {
				previousIsolateProcessGroupAnnotationValue = previousAnnotations[api.IsolateProcessGroupAnnotation]
			}
		}

		newIsolateProcessGroupAnnotationValue := castedObj.Annotations[api.IsolateProcessGroupAnnotation]
		if previousIsolateProcessGroupAnnotationValue != newIsolateProcessGroupAnnotationValue {
			podClient.Logger.Info("Got change in isolate process group annotation", "previous", previousIsolateProcessGroupAnnotationValue, "new", newIsolateProcessGroupAnnotationValue)
			podClient.TimestampFeed <- time.Now().Unix()
			// In this case we can return as the timestamp feed already has a new value.
			return
		}

		annotation := castedObj.Annotations[api.OutdatedConfigMapAnnotation]
		if annotation == "" {
			return
		}

		timestamp, err := strconv.ParseInt(annotation, 10, 64)
		if err != nil {
			podClient.Logger.Error(err, "Error parsing annotation", "key", api.OutdatedConfigMapAnnotation, "rawAnnotation", annotation)
			return
		}

		podClient.TimestampFeed <- timestamp
	}
}

// OnDelete will get the final state of the item if it is known, otherwise
// it will get an object of type DeletedFinalStateUnknown. This can
// happen if the watch is closed and misses the delete event and we don't
// notice the deletion until the subsequent re-list.
func (podClient *kubernetesClient) OnDelete(_ any) {}
