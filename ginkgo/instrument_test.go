package ginkgo_test

import (
	"github.com/deployagram/deployagram-go/core"
	deployagramginkgo "github.com/deployagram/deployagram-go/ginkgo"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
)

var _ = ginkgo.Describe("EmailerSuite", func() {
	deployagramginkgo.Instrument(deployagramginkgo.Config{
		Name: "EmailerSuite",
		ProxyConfig: func() map[string]string {
			return core.Route("DontForget", "ORG_ctm_01m33xaqvq0975h46w6bb18098:DontForget", "Emailer/email",
				"http://host.docker.internal:9/Emailer/email")
		},
	})

	ginkgo.It("first spec", func() {
		gomega.Expect(1 + 1).To(gomega.Equal(2))
	})

	ginkgo.It("second spec", func() {
		gomega.Expect("deployagram").To(gomega.HavePrefix("deploy"))
	})
})
