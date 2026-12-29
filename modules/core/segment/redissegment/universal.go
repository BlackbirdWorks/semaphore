package redissegment

import (
	"github.com/redis/go-redis/v9"
)

// Universal is a go-redis client made from the settings of the caller, with its kind known from those settings. It
// is what [Dial] and the relay build: [redis.NewUniversalClient] decides the kind from the settings and gives the
// client back as an interface, so the kind is kept here, where the choice is made, and no caller has to find it out
// from the type of the client.
type Universal struct {
	redis.UniversalClient

	node    *redis.Client
	cluster *redis.ClusterClient
	// failover is a client that finds its primary through sentinels.
	failover bool
}

// NewUniversal makes the client that [redis.NewUniversalClient] makes for opts, by the same choice: a master name with
// a latency route, a random route or the cluster mode is a failover cluster client, a master name alone is a failover
// client, more than one address or the cluster mode is a cluster client, else a node client. It sends nothing.
func NewUniversal(opts *redis.UniversalOptions) *Universal {
	switch {
	case opts.MasterName != "" && (opts.RouteByLatency || opts.RouteRandomly || opts.IsClusterMode):
		cluster := redis.NewFailoverClusterClient(opts.Failover())

		return &Universal{UniversalClient: cluster, cluster: cluster, failover: true}
	case opts.MasterName != "":
		node := redis.NewFailoverClient(opts.Failover())

		return &Universal{UniversalClient: node, node: node, failover: true}
	case len(opts.Addrs) > 1 || opts.IsClusterMode:
		cluster := redis.NewClusterClient(opts.Cluster())

		return &Universal{UniversalClient: cluster, cluster: cluster}
	default:
		node := redis.NewClient(opts.Simple())

		return &Universal{UniversalClient: node, node: node}
	}
}

// Cluster is the client as a cluster client, nil for a node client.
func (u *Universal) Cluster() *redis.ClusterClient { return u.cluster }

// Describe fills Deployment, Primaries, Node and Sockets of the options from the client: a cluster client is
// DeploymentCluster, with itself as the finder of the primary; a failover node client is DeploymentSentinel; any other
// is DeploymentStandalone. Sockets is what the client reports of its timeouts. New cannot find out the deployment of a
// client that it is given and refuses an unset one, so a caller that makes its own client sets Deployment (and
// Primaries for a cluster) itself.
func (u *Universal) Describe(dst *Options) {
	switch {
	case u.cluster != nil:
		opts := u.cluster.Options()

		dst.Deployment, dst.Primaries, dst.Node = DeploymentCluster, u.cluster, nil
		dst.Sockets = &SocketTimeouts{
			ContextTimeoutEnabled: opts.ContextTimeoutEnabled, Read: opts.ReadTimeout, Write: opts.WriteTimeout,
			Dial: opts.DialTimeout,
		}
	case u.node != nil:
		opts := u.node.Options()

		dst.Deployment, dst.Primaries, dst.Node = DeploymentStandalone, nil, u.node
		if u.failover {
			dst.Deployment = DeploymentSentinel
		}

		dst.Sockets = &SocketTimeouts{
			ContextTimeoutEnabled: opts.ContextTimeoutEnabled, Read: opts.ReadTimeout, Write: opts.WriteTimeout,
			Dial: opts.DialTimeout,
		}
	}
}
