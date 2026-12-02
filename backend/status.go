package backend

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/PelicanPlatform/classad/classad"
	corev1 "k8s.io/api/core/v1"

	"github.com/bbockelm/golang-gahp/blah"

	"github.com/bbockelm/k8s-gahp/internal/podspec"
	"github.com/bbockelm/k8s-gahp/internal/proto"
)

// Result is recorded on the pod (and in the state directory) once the
// outputs are in Iwd.
type Result struct {
	Exit    proto.Exit `json:"exit"`
	Missing []string   `json:"missing,omitempty"`
	Node    string     `json:"node,omitempty"`
}

// fatalWaiting are container waiting reasons that will not fix themselves.
var fatalWaiting = map[string]bool{
	"ImagePullBackOff":           true,
	"InvalidImageName":           true,
	"ErrImageNeverPull":          true,
	"CreateContainerConfigError": true,
	"CreateContainerError":       true,
}

func flatten(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	return blah.Truncate(s, 1024)
}

func heldAd(id, reason string) *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttrString("BatchJobId", id)
	ad.InsertAttr("JobStatus", blah.StatusHeld)
	ad.InsertAttrString("HoldReason", flatten(reason))
	return ad
}

func stateAd(id string, status int64) *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttrString("BatchJobId", id)
	ad.InsertAttr("JobStatus", status)
	return ad
}

// transferOf parses the pod's transfer record; see verifiedTransfer.
func transferOf(pod *corev1.Pod) (podspec.Transfer, error) {
	var tr podspec.Transfer
	if err := json.Unmarshal([]byte(pod.Annotations[podspec.AnnotTransfer]), &tr); err != nil {
		return tr, fmt.Errorf("pod %s has a corrupt transfer record: %w", pod.Name, err)
	}
	return tr, nil
}

// resultAd is the status of a job whose outputs have been delivered.
func resultAd(id string, r *Result, tr podspec.Transfer) *classad.ClassAd {
	ex := r.Exit
	switch {
	case ex.Error != "":
		return heldAd(id, "The job did not run: "+ex.Error)
	case len(r.Missing) > 0:
		return heldAd(id, "Output files missing in the pod: "+strings.Join(r.Missing, ", "))
	case ex.OOMKilled:
		if tr.MemoryMB > 0 {
			return heldAd(id, fmt.Sprintf("The job used more memory than it requested (%d MB) and was killed", tr.MemoryMB))
		}
		return heldAd(id, "The job ran out of memory and was killed")
	case ex.TimedOut:
		return heldAd(id, fmt.Sprintf("The job exceeded its runtime of %d seconds (batch_runtime) and was killed", tr.MaxSeconds))
	}
	ad := stateAd(id, blah.StatusCompleted)
	if ex.Signal != 0 {
		ad.InsertAttrBool("ExitBySignal", true)
		ad.InsertAttr("ExitSignal", int64(ex.Signal))
	} else {
		ad.InsertAttrBool("ExitBySignal", false)
		ad.InsertAttr("ExitCode", int64(ex.ExitCode))
	}
	ad.InsertAttrFloat("RemoteWallClockTime", ex.WallSeconds)
	ad.InsertAttrFloat("RemoteUserCpu", ex.UserSeconds)
	ad.InsertAttrFloat("RemoteSysCpu", ex.SysSeconds)
	if ex.MaxRSSKB > 0 {
		ad.InsertAttr("ImageSize", ex.MaxRSSKB)
	}
	if r.Node != "" {
		ad.InsertAttrString("WorkerNode", r.Node)
	}
	return ad
}

func containerStatus(statuses []corev1.ContainerStatus, name string) *corev1.ContainerStatus {
	for i := range statuses {
		if statuses[i].Name == name {
			return &statuses[i]
		}
	}
	return nil
}

// podStatus maps a pod managed by this GAHP, already verified, to a status
// ad. transferErr is the last failure staging this job in or out, if the
// latest attempt failed; it is reported as an error so the gridmanager
// counts it.
func podStatus(id string, pod *corev1.Pod, transferErr error) (*classad.ClassAd, error) {
	if raw := pod.Annotations[podspec.AnnotResult]; raw != "" {
		var r Result
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			return nil, fmt.Errorf("pod %s has a corrupt result record: %w", id, err)
		}
		tr, err := transferOf(pod)
		if err != nil {
			return nil, err
		}
		return resultAd(id, &r, tr), nil
	}
	if pod.DeletionTimestamp != nil {
		return heldAd(id, "The pod was deleted before the job finished"), nil
	}
	switch pod.Status.Phase {
	case corev1.PodPending:
		for _, cs := range append(append([]corev1.ContainerStatus{}, pod.Status.InitContainerStatuses...), pod.Status.ContainerStatuses...) {
			if w := cs.State.Waiting; w != nil && fatalWaiting[w.Reason] {
				return heldAd(id, fmt.Sprintf("Container %s cannot start: %s: %s", cs.Name, w.Reason, w.Message)), nil
			}
			if t := cs.State.Terminated; t != nil && t.ExitCode != 0 && cs.Name == proto.InstallContainer {
				return heldAd(id, fmt.Sprintf("The runner could not be installed in the pod: %s %s", t.Reason, t.Message)), nil
			}
		}
		return stateAd(id, blah.StatusIdle), nil
	case corev1.PodRunning:
		if transferErr != nil {
			return nil, transferErr
		}
		return stateAd(id, blah.StatusRunning), nil
	case corev1.PodSucceeded, corev1.PodFailed:
		// The runner exits only after the GAHP has the outputs, which
		// records a result first; ending without one means the pod died.
		why := pod.Status.Reason
		if pod.Status.Message != "" {
			why += ": " + pod.Status.Message
		}
		if cs := containerStatus(pod.Status.ContainerStatuses, proto.JobContainer); cs != nil && cs.State.Terminated != nil {
			t := cs.State.Terminated
			switch {
			case t.Reason == "OOMKilled":
				why = "the job container was killed for exceeding its memory limit"
			case why == "":
				why = fmt.Sprintf("the job container exited with code %d (%s) %s", t.ExitCode, t.Reason, t.Message)
			}
		}
		if why == "" {
			why = "unknown reason"
		}
		if transferErr != nil {
			why += "; last transfer error: " + transferErr.Error()
		}
		return heldAd(id, "The pod ended before its outputs were collected: "+why), nil
	default:
		return stateAd(id, blah.StatusIdle), nil
	}
}

// legacyStatus reports a pod created by the blahp's kubernetes scripts,
// which have none of this GAHP's records: only the phase is known.
func legacyStatus(id string, pod *corev1.Pod) *classad.ClassAd {
	switch pod.Status.Phase {
	case corev1.PodRunning:
		return stateAd(id, blah.StatusRunning)
	case corev1.PodSucceeded, corev1.PodFailed:
		ad := stateAd(id, blah.StatusCompleted)
		code := int32(0)
		if len(pod.Status.ContainerStatuses) > 0 && pod.Status.ContainerStatuses[0].State.Terminated != nil {
			code = pod.Status.ContainerStatuses[0].State.Terminated.ExitCode
		}
		ad.InsertAttrBool("ExitBySignal", false)
		ad.InsertAttr("ExitCode", int64(code))
		return ad
	default:
		return stateAd(id, blah.StatusIdle)
	}
}

func jsonString(v any) (string, error) {
	b, err := json.Marshal(v)
	return string(b), err
}
