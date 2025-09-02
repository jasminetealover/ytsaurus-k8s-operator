package components

import (
	"context"
	"fmt"

	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
	"sigs.k8s.io/controller-runtime/pkg/log"

	ytv1 "github.com/ytsaurus/ytsaurus-k8s-operator/api/v1"
	"github.com/ytsaurus/ytsaurus-k8s-operator/pkg/apiproxy"
	"github.com/ytsaurus/ytsaurus-k8s-operator/pkg/consts"
	"github.com/ytsaurus/ytsaurus-k8s-operator/pkg/resources"
	"github.com/ytsaurus/ytsaurus-k8s-operator/pkg/ytconfig"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type TabletBalancer struct {
	localServerComponent
	cfgen          *ytconfig.Generator
	ytsaurusClient internalYtsaurusClient
	master         Component
	secret         *resources.StringSecret
}

func NewTabletBalancer(cfgen *ytconfig.Generator, ytsaurus *apiproxy.Ytsaurus, yc *YtsaurusClient, m Component) *TabletBalancer {
	l := cfgen.GetComponentLabeller(consts.TabletBalancerType, "")

	resource := ytsaurus.GetResource()
	srv := newServer(
		l,
		ytsaurus,
		&resource.Spec.TabletBalancer.InstanceSpec,
		"/usr/bin/ytserver-tablet-balancer",
		"ytserver-tablet-balancer.yson",
		func() ([]byte, error) {
			return cfgen.GetTabletBalancerConfig(resource.Spec.TabletBalancer)
		},
		consts.TabletBalancerMonitoringPort,
		WithContainerPorts(corev1.ContainerPort{
			Name:          consts.YTRPCPortName,
			ContainerPort: consts.TabletBalancerRPCPort,
			Protocol:      corev1.ProtocolTCP,
		}),
	)

	return &TabletBalancer{
		localServerComponent: newLocalServerComponent(l, ytsaurus, srv),
		cfgen:                cfgen,
		ytsaurusClient:       yc,
		master:               m,
		secret:               resources.NewStringSecret(l.GetSecretName(), l, ytsaurus.APIProxy()),
	}
}

func (tb *TabletBalancer) Fetch(ctx context.Context) error {
	return resources.Fetch(ctx,
		tb.server,
		tb.secret,
	)
}

func (tb *TabletBalancer) Status(ctx context.Context) (ComponentStatus, error) {
	return tb.doSync(ctx, true)
}

func (tb *TabletBalancer) Sync(ctx context.Context) error {
	_, err := tb.doSync(ctx, false)
	return err
}

func (tb *TabletBalancer) doSync(ctx context.Context, dry bool) (ComponentStatus, error) {
	var err error

	if ytv1.IsReadyToUpdateClusterState(tb.ytsaurus.GetClusterState()) && tb.server.needUpdate() {
		return SimpleStatus(SyncStatusNeedLocalUpdate), err
	}

	if tb.ytsaurus.GetClusterState() == ytv1.ClusterStateUpdating {
		if status, err := handleUpdatingClusterState(ctx, tb.ytsaurus, tb, &tb.localComponent, tb.server, dry); status != nil {
			return *status, err
		}
	}

	masterStatus, err := tb.master.Status(ctx)
	if err != nil {
		return masterStatus, err
	}
	if !IsRunningStatus(masterStatus.SyncStatus) {
		return WaitingStatus(SyncStatusBlocked, tb.master.GetFullName()), err
	}

	if tb.secret.NeedSync(consts.TokenSecretKey, "") {
		if !dry {
			secretSpec := tb.secret.Build()
			secretSpec.StringData = map[string]string{
				consts.TokenSecretKey: ytconfig.RandString(30),
			}
			err = tb.secret.Sync(ctx)
		}
		return WaitingStatus(SyncStatusPending, tb.secret.Name()), err
	}

	if tb.NeedSync() {
		if !dry {
			err = tb.server.Sync(ctx)
		}
		return WaitingStatus(SyncStatusPending, "components"), err
	}

	if !tb.server.arePodsReady(ctx) {
		return WaitingStatus(SyncStatusBlocked, "pods"), err
	}

	if tb.ytsaurus.IsStatusConditionTrue(consts.ConditionTabletBalancerInitialized) {
		return SimpleStatus(SyncStatusReady), err
	}

	var ytClient yt.Client
	if tb.ytsaurus.GetClusterState() != ytv1.ClusterStateUpdating {
		ytClientStatus, err := tb.ytsaurusClient.Status(ctx)
		if err != nil {
			return ytClientStatus, err
		}
		if ytClientStatus.SyncStatus != SyncStatusReady {
			return WaitingStatus(SyncStatusBlocked, tb.ytsaurusClient.GetFullName()), err
		}

		if !dry {
			ytClient = tb.ytsaurusClient.GetYtClient()

			err = tb.createUser(ctx, ytClient)
			if err != nil {
				return WaitingStatus(SyncStatusPending, "create tablet balancer user"), err
			}
		}
	}

	if !dry {
		err = tb.init(ctx, ytClient)
		if err != nil {
			return WaitingStatus(SyncStatusPending, fmt.Sprintf("%s initialization", tb.GetFullName())), err
		}

		tb.ytsaurus.SetStatusCondition(metav1.Condition{
			Type:    consts.ConditionTabletBalancerInitialized,
			Status:  metav1.ConditionTrue,
			Reason:  "InitTabletBalancerCompleted",
			Message: "Init tablet balancer successfully completed",
		})
	}

	return WaitingStatus(SyncStatusPending, fmt.Sprintf("setting %s condition", consts.ConditionTabletBalancerInitialized)), err
}

func (tb *TabletBalancer) createUser(ctx context.Context, ytClient yt.Client) (err error) {
	logger := log.FromContext(ctx)

	token, _ := tb.secret.GetValue(consts.TokenSecretKey)
	err = CreateUser(ctx, ytClient, "tablet_balancer", token, true)
	if err != nil {
		logger.Error(err, "Creating user 'tablet_balancer' failed")
		return err
	}

	return nil
}

func (tb *TabletBalancer) init(ctx context.Context, ytClient yt.Client) (err error) {
	logger := log.FromContext(ctx)

	_, err = ytClient.CreateNode(
		ctx,
		ypath.Path("//sys/tablet_balancer/config"),
		yt.NodeDocument,
		&yt.CreateNodeOptions{
			Attributes: map[string]interface{}{
				"value": map[string]interface{}{
					"enable": true,
				},
			},
			Recursive:      true,
			IgnoreExisting: true,
		},
	)
	if err != nil {
		logger.Error(err, "Creating document '//sys/tablet_balancer/config' failed")
		return err
	}

	return nil
}
