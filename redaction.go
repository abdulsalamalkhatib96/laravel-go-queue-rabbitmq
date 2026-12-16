package rabbitmq

func (Config) String() string     { return "rabbitmq.Config{redacted}" }
func (c Config) GoString() string { return c.String() }

// MarshalJSON keeps connection and authentication secrets out of structured logs.
func (Config) MarshalJSON() ([]byte, error) { return []byte(`"[redacted]"`), nil }

func (ManagementConfig) String() string               { return "rabbitmq.ManagementConfig{redacted}" }
func (c ManagementConfig) GoString() string           { return c.String() }
func (ManagementConfig) MarshalJSON() ([]byte, error) { return []byte(`"[redacted]"`), nil }
func (*Management) String() string                    { return "rabbitmq.Management{redacted}" }
func (m *Management) GoString() string                { return m.String() }
func (*Driver) String() string                        { return "rabbitmq.Driver{redacted}" }
func (d *Driver) GoString() string                    { return d.String() }
