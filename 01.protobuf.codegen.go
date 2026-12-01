package egq

//go:generate protoc --proto_path=.proto --go_opt=Megq.proto=github.com/egdaemon/egq/egqpb --go_opt=paths=source_relative --go_out=egqpb egq.proto
