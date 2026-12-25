package service

import (
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
)

func TestRegistrySnapshotLogging(t *testing.T) {
	logger, hook := test.NewNullLogger()
	logger.SetLevel(logrus.DebugLevel)
	original := serviceLog
	serviceLog = logger.WithField("component", "service")
	t.Cleanup(func() { serviceLog = original })

	s := NewMetaService(&Descriptor{Name: "probe", Registry: testRegistry(t)})
	require.NotNil(t, s)
	t.Cleanup(s.CloseMessaging)
	r := s.Registrar()
	require.True(t, r.Register())
	require.Nil(t, r.StatusList())
	entry := hook.LastEntry()
	require.NotNil(t, entry)
	require.Equal(t, logrus.DebugLevel, entry.Level)
	require.Equal(t, "no_responders", entry.Data["reason"])
	require.Equal(t, EndpointServiceInfo, entry.Data["subject"])

	// Even a query for all services is explicit when made by the caller.
	hook.Reset()
	require.Nil(t, r.QueryStatusList(nil))
	require.NotNil(t, hook.LastEntry())
	require.Equal(t, logrus.WarnLevel, hook.LastEntry().Level)

	s.CloseMessaging()
	hook.Reset()
	require.True(t, r.Register())
	require.NotNil(t, hook.LastEntry())
	require.Equal(t, logrus.WarnLevel, hook.LastEntry().Level)
}
