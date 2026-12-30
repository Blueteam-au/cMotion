# Compare EBS ownership before maintenance

The optional EBS check is a read-only comparison. It cannot detach a disk, fence a writer, authorize a move or establish that the input is still current. No AWS credentials or SDK are needed by the plugin. The provider record and the Kubernetes inventory are independent reads.

## Procedure

Use a trusted [AWS CLI](https://docs.aws.amazon.com/cli/latest/reference/ec2/describe-volumes.html), an explicit account profile and region, and read access to the selected cluster. Independently identify the volume IDs belonging to the selected Pods. Request only those volumes. The report omits provider identifiers, tags and attachment device names. Keep the input private.

```sh
set -o pipefail
aws --profile "$AWS_PROFILE" --region "$AWS_REGION" ec2 describe-volumes \
  --volume-ids "$VOLUME_ID" --output json --no-cli-pager |
  kubectl cmotion plan statefulset/postgres -n sales --to worker-02 --ebs-evidence -
```

For more than one volume supply all selected IDs in one request. Alternatively pass a trusted regular JSON file. A separate `--cri-evidence` can use a second file or stdin if available. Use only one stdin reader. The same option is available to native `check`, `move --dry-run` and `evacuate node/… --dry-run`. The flag requests the cluster-wide PV alias audit. A missing permission fails the inspection.

The input is the [DescribeVolumes response](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_DescribeVolumes.html) in AWS CLI JSON format, at most 4 MiB. A partial page, duplicate or unrelated volume ID, empty result or an input with no selected, eligible EBS claim fails the comparison. If only part of the eligible inventory is covered, the missing disks have per-volume blockers. Do not upload the raw response.

## Read the result

Inspect each Pod's `volumes[].ebs` and `volumes[].blockers`. The individual comparisons are independent.

| Field | What the observation checks |
| --- | --- |
| `found` | The EC2 disk ID matches the PV's CSI handle |
| `capacityMatches` | [Volume.Size](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_Volume.html) in GiB equals the exact PV capacity. A missing or different value adds a blocker independently of the [PVC status](claim-state.md). |
| `workerIDsMatch` | Both [node provider IDs](https://github.com/kubernetes/cloud-provider-aws/blob/master/pkg/providers/v1/instances.go) use the zonal EC2 form and match the distinct [CSI node instance IDs](https://github.com/kubernetes-sigs/aws-ebs-csi-driver/blob/master/pkg/driver/node.go) |
| `zoneMatches` | The observation and both worker zones agree, as required for [EBS attachment](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-attaching-volume.html) |
| `singleAttachment` | The [volume](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_Volume.html) is in use, explicitly has [Multi-Attach](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-volumes-multi.html) disabled and has one attachment record |
| `sourceMatches` | That [EC2 attachment](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_VolumeAttachment.html) is attached to the expected source instance and agrees with a single healthy, required VolumeAttachment for the PV |

Missing or enabled deletion on instance termination, a managed volume or an Outpost requires a separate check. Only `ebs.csi.aws.com` is compared. [EKS Auto Mode](https://docs.aws.amazon.com/eks/latest/userguide/ebs-csi.html) has a separate controller. The alias audit also checks matching handles on Auto Mode PVs and legacy in-tree AWS disk names. A missing alias cannot rule out other writers.

Even a complete match retains the source unpublish and provider release blocker. A native `check` exits nonzero on blockers. The plugin has no reliable way to infer account, region, freshness, guest mounts, application consistency or a future successful attachment from this data. Never force-detach a live writer. These comparisons have been tested with synthetic provider responses and Kubernetes inventories. The live attached-disk tests use the lab CSI driver and do not qualify EC2.
